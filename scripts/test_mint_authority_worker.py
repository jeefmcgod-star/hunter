import base64
import json
import os
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from threading import Event
from unittest.mock import patch

from app.db import connect, run_write_transaction
from app.mint_authority import MintAuthorityWorker, latest_authority_claims
from app.token_analysis import _authority_resolution
from app.token_creation import TOKEN_PROGRAM_ID
from scripts.run_discord_bot import _authority_summary


MINT = "So11111111111111111111111111111111111111112"
CREATE_SIGNATURE = "1" * 88


class _Response:
    def __init__(self, payload, status_code=200, headers=None):
        self.payload = payload
        self.status_code = status_code
        self.headers = headers or {}

    def json(self):
        return self.payload


class _Client:
    def __init__(
        self, owner=TOKEN_PROGRAM_ID, status_code=200, missing=False,
        retry_after=None,
    ):
        self.owner = owner
        self.status_code = status_code
        self.missing = missing
        self.retry_after = retry_after
        self.calls = []
        self.closed = False

    def post(self, url, json):
        self.calls.append(json["id"])
        data = bytearray(82)
        data[44] = 6
        data[45] = 1
        payload = {
            "jsonrpc": "2.0",
            "id": json["id"],
            "result": {
                "context": {"slot": 123},
                "value": None if self.missing else {
                    "owner": self.owner,
                    "space": len(data),
                    "data": [base64.b64encode(data).decode("ascii"), "base64"],
                },
            },
        }
        headers = (
            {"retry-after": str(self.retry_after)}
            if self.retry_after is not None else None
        )
        return _Response(payload, self.status_code, headers)

    def close(self):
        self.closed = True


class _CreationClient:
    def __init__(self, *, mint=MINT, signature=CREATE_SIGNATURE, result=None):
        self.mint = mint
        self.signature = signature
        self.result = result
        self.calls = []

    def post(self, url, json):
        self.calls.append(json)
        result = self.result
        if result is None:
            result = {
                "blockTime": int(time.time()) - 3600,
                "transaction": {
                    "signatures": [self.signature],
                    "message": {
                        "accountKeys": [self.mint],
                        "instructions": [{
                            "program": "spl-token",
                            "parsed": {
                                "type": "initializeMint",
                                "info": {"mint": self.mint},
                            },
                        }],
                    },
                },
                "meta": {"err": None},
            }
        return _Response({
            "jsonrpc": "2.0",
            "id": json["id"],
            "result": result,
        })

    def close(self):
        pass


class MintAuthorityWorkerTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tempdir.name) / "hunter-test.db"
        connection = connect(self.db_path)
        run_write_transaction(
            connection,
            "insert_test_candidate",
            lambda: connection.execute(
                "INSERT INTO candidates(mint,first_seen_at) VALUES(?,?)",
                (MINT, "2026-01-01T00:00:00+00:00"),
            ),
            component="test",
        )
        now = datetime.now(timezone.utc).isoformat()
        signature = "migration-signature"
        pool = "11111111111111111111111111111111"
        evidence = {
            "pumpportal_migration_event": True,
            "event": {
                "txType": "migrate", "mint": MINT,
                "signature": signature, "pool": pool,
            },
            "received_at": now,
        }
        def insert_verified_migration():
            connection.execute(
                """INSERT INTO snapshots
                (mint,ts,found,market_cap_usd,pair_address,pairing_status,
                 target_token_mint,market_source)
                VALUES (?,?,1,30000,?,'verified_exact_mint',?,'solana_tracker')""",
                (MINT, now, pool, MINT),
            )
            connection.execute(
                """INSERT INTO token_lifecycle_observations
                (snapshot_id,mint,launchpad,status,observed_at,source,
                 migration_signature,destination_pool,evidence_json)
                VALUES (last_insert_rowid(),?,'pump.fun','MIGRATED_CONFIRMED',?,
                        'pumpportal',?,?,?)""",
                (MINT, now, signature, pool, json.dumps(evidence)),
            )

        run_write_transaction(
            connection, "insert_verified_migration", insert_verified_migration,
            component="test",
        )
        connection.close()
        self.stop_event = Event()

    def tearDown(self):
        self.tempdir.cleanup()

    def _insert_pending_creation_event(self, *, event=None, market_cap=30_000):
        event = event or {
            "txType": "create",
            "mint": MINT,
            "signature": CREATE_SIGNATURE,
        }
        now = datetime.now(timezone.utc).isoformat()
        connection = connect(self.db_path)

        def persist():
            connection.execute(
                """INSERT INTO snapshots
                (mint,ts,found,market_cap_usd)
                VALUES (?,?,1,?)""",
                (MINT, now, market_cap),
            )
            connection.execute(
                """INSERT INTO token_lifecycle_observations
                (snapshot_id,mint,status,observed_at,source)
                VALUES (last_insert_rowid(),?,'MIGRATED_CONFIRMED',?,'test')""",
                (MINT, now),
            )
            connection.execute(
                """INSERT INTO pumpportal_token_creation_event_inbox
                (event_id,mint,received_at,event_json,processing_status)
                VALUES (?,?,?,?,'candidate_saved')""",
                (
                    event.get("signature", CREATE_SIGNATURE),
                    MINT,
                    now,
                    json.dumps(event),
                ),
            )

        run_write_transaction(
            connection, "test_insert_pending_creation_event", persist,
            component="test",
        )
        connection.close()

    def test_creation_time_requires_finalized_exact_signature_and_mint(self):
        self._insert_pending_creation_event()
        client = _CreationClient()
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=client
        )

        result = worker.collect_mint_creation_once()

        self.assertEqual(result, {"attempted": 1, "verified": 1, "failed": 0})
        self.assertEqual(client.calls[0]["method"], "getTransaction")
        self.assertEqual(client.calls[0]["params"][1]["commitment"], "finalized")
        connection = connect(self.db_path)
        observation = connection.execute(
            """SELECT verification_status,block_time,evidence_json
            FROM mint_creation_observations WHERE mint=? AND signature=?""",
            (MINT, CREATE_SIGNATURE),
        ).fetchone()
        connection.close()
        self.assertEqual(observation[0], "verified")
        self.assertIsNotNone(observation[1])
        self.assertTrue(json.loads(observation[2])["mint_in_account_keys"])
        self.assertTrue(
            json.loads(observation[2])["mint_initialization_instruction"]
        )

    def test_creation_time_lookup_includes_100k_market_cap(self):
        self._insert_pending_creation_event(market_cap=100_000)
        client = _CreationClient()
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=client
        )

        result = worker.collect_mint_creation_once()

        self.assertEqual(result, {"attempted": 1, "verified": 1, "failed": 0})
        self.assertEqual(len(client.calls), 1)

    def test_creation_time_lookup_includes_verified_pre_migration_candidate(self):
        self._insert_pending_creation_event(market_cap=7_999)
        connection = connect(self.db_path)
        observed_at = datetime.now(timezone.utc).isoformat()
        evidence = {
            "pumpportal_token_creation_event": True,
            "event": {
                "txType": "create",
                "mint": MINT,
                "signature": CREATE_SIGNATURE,
            },
        }

        def persist_premigration_lifecycle():
            connection.execute(
                """UPDATE token_lifecycle_observations
                SET status='CURVE_ACTIVE'"""
            )
            snapshot_id = connection.execute(
                """SELECT id FROM snapshots
                WHERE market_cap_usd=7_999 ORDER BY id DESC LIMIT 1"""
            ).fetchone()[0]
            connection.execute(
                """UPDATE token_lifecycle_observations
                SET launchpad='pump.fun',status='PRE_MIGRATION_CONFIRMED',
                    observed_at=?,source='pumpportal',evidence_json=?
                WHERE snapshot_id=?""",
                (observed_at, json.dumps(evidence), snapshot_id),
            )

        run_write_transaction(
            connection,
            "test_prepare_premigration_creation_event",
            persist_premigration_lifecycle,
            component="test",
        )
        connection.close()
        client = _CreationClient()
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=client
        )

        result = worker.collect_mint_creation_once()

        self.assertEqual(result, {"attempted": 1, "verified": 1, "failed": 0})
        self.assertEqual(len(client.calls), 1)

    def test_creation_time_lookup_excludes_market_cap_above_100k(self):
        self._insert_pending_creation_event(market_cap=100_001)
        client = _CreationClient()
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=client
        )

        result = worker.collect_mint_creation_once()

        self.assertEqual(result, {"attempted": 0, "verified": 0, "failed": 0})
        self.assertEqual(client.calls, [])

    def test_creation_time_rejects_transaction_without_exact_mint(self):
        self._insert_pending_creation_event()
        client = _CreationClient(
            result={
                "blockTime": int(time.time()) - 3600,
                "transaction": {
                    "signatures": [CREATE_SIGNATURE],
                    "message": {
                        "accountKeys": [
                            "11111111111111111111111111111111"
                        ],
                        "instructions": [],
                    },
                },
                "meta": {"err": None},
            }
        )
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=client
        )

        result = worker.collect_mint_creation_once()

        self.assertEqual(result, {"attempted": 1, "verified": 0, "failed": 1})
        connection = connect(self.db_path)
        observation = connection.execute(
            """SELECT verification_status,block_time,error
            FROM mint_creation_observations WHERE mint=? AND signature=?""",
            (MINT, CREATE_SIGNATURE),
        ).fetchone()
        connection.close()
        self.assertEqual(observation[0], "rejected")
        self.assertIsNone(observation[1])
        self.assertEqual(observation[2], "mint_not_in_creation_transaction")

    def test_worker_persists_both_direct_authority_results(self):
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=_Client()
        )
        result = worker.collect_once()
        self.assertEqual(result, {"attempted": 1, "verified": 1, "failed": 0})

        connection = connect(self.db_path)
        direct, _ = latest_authority_claims(connection, MINT)
        resolution = _authority_resolution(
            connection, MINT, direct["observed_at"]
        )
        connection.close()
        self.assertEqual(direct["source"], "direct_rpc_getAccountInfo")
        self.assertEqual(direct["slot"], 123)
        self.assertEqual(direct["mint_authority"]["status"], "absent")
        self.assertEqual(direct["freeze_authority"]["status"], "absent")
        self.assertEqual(
            resolution["fields"]["mint_authority"]["current_status"], "absent"
        )
        self.assertEqual(
            resolution["fields"]["freeze_authority"]["current_status"], "absent"
        )
        summary = _authority_summary({"authority_evidence": resolution})
        self.assertIn("mint authority: disabled", summary)
        self.assertIn("freeze authority: disabled", summary)
        self.assertIn("direct on-chain", summary)

    def test_untrusted_account_owner_is_persisted_as_unknown(self):
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=_Client(owner="11111111111111111111111111111111")
        )
        result = worker.collect_once()
        self.assertEqual(result["verified"], 0)
        connection = connect(self.db_path)
        row = connection.execute(
            """SELECT mint_authority_status,freeze_authority_status,
                      verification_status FROM mint_authority_observations
               WHERE mint=? ORDER BY id DESC LIMIT 1""",
            (MINT,),
        ).fetchone()
        connection.close()
        self.assertEqual(tuple(row), ("unknown", "unknown", "unverified"))

    def test_rpc_429_is_warned_without_traceback_and_persisted_unknown(self):
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=_Client(status_code=429)
        )
        with self.assertLogs("app.mint_authority", level="WARNING") as captured:
            result = worker.collect_once()

        self.assertEqual(result, {"attempted": 1, "verified": 0, "failed": 1})
        message = "\n".join(record.getMessage() for record in captured.records)
        self.assertIn("http_status=429", message)
        self.assertIn("cooldown_seconds=30.0", message)
        self.assertFalse(any(record.exc_info for record in captured.records))

        connection = connect(self.db_path)
        row = connection.execute(
            """SELECT mint_authority_status,freeze_authority_status,
                      verification_status,parse_status,error,evidence_json
               FROM mint_authority_observations
               WHERE mint=? ORDER BY id DESC LIMIT 1""",
            (MINT,),
        ).fetchone()
        connection.close()
        self.assertEqual(tuple(row[:5]), (
            "unknown", "unknown", "unverified", "transport_error",
            "RPC HTTP status 429",
        ))
        self.assertEqual(json.loads(row[5])["http_status"], 429)

    def test_rpc_429_honors_retry_after_and_defers_remaining_batch(self):
        second_mint = "11111111111111111111111111111111"
        connection = connect(self.db_path)
        run_write_transaction(
            connection,
            "insert_second_test_candidate",
            lambda: connection.execute(
                "INSERT INTO candidates(mint,first_seen_at) VALUES(?,?)",
                (second_mint, "2026-01-01T00:00:00+00:00"),
            ),
            component="test",
        )
        connection.close()
        client = _Client(status_code=429, retry_after="7")
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=client
        )

        with self.assertLogs("app.mint_authority", level="WARNING") as captured:
            result = worker.collect_once()

        self.assertEqual(result, {"attempted": 1, "verified": 0, "failed": 1})
        self.assertEqual(len(client.calls), 1)
        self.assertIn(client.calls[0], {MINT, second_mint})
        self.assertIn("cooldown_seconds=7.0", captured.records[0].getMessage())
        self.assertGreaterEqual(
            worker._cooldown_until, time.monotonic() + 6.9
        )
        self.assertEqual(
            worker.collect_once(),
            {"attempted": 0, "verified": 0, "failed": 0},
        )
        self.assertEqual(len(client.calls), 1)

    def test_missing_mint_account_is_not_treated_as_authority_free(self):
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=_Client(missing=True)
        )
        result = worker.collect_once()
        self.assertEqual(result, {"attempted": 1, "verified": 0, "failed": 1})

        connection = connect(self.db_path)
        row = connection.execute(
            """SELECT mint_authority_status,freeze_authority_status,
                      verification_status,parse_status,error
               FROM mint_authority_observations
               WHERE mint=? ORDER BY id DESC LIMIT 1""",
            (MINT,),
        ).fetchone()
        connection.close()
        self.assertEqual(tuple(row), (
            "unknown", "unknown", "unverified", "account_not_found",
            "The requested mint account was not present at the observed slot.",
        ))

    def test_worker_does_not_refresh_a_fresh_verified_observation(self):
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=_Client()
        )
        worker.collect_once()
        connection = connect(self.db_path)
        due = worker._candidate_mints(connection)
        connection.close()
        self.assertEqual(due, [])

    def test_authority_rpc_skips_candidates_without_verified_migration(self):
        connection = connect(self.db_path)
        run_write_transaction(
            connection,
            "remove_migration_for_rpc_test",
            lambda: connection.execute(
                "DELETE FROM token_lifecycle_observations"
            ),
            component="test",
        )
        connection.close()
        client = _Client()
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=client
        )

        self.assertEqual(
            worker.collect_once(),
            {"attempted": 0, "verified": 0, "failed": 0},
        )
        self.assertEqual(client.calls, [])

    def test_rpc_request_interval_cannot_exceed_three_requests_per_second(self):
        with patch.dict(
            os.environ,
            {"SOLANA_RPC_MIN_INTERVAL_SECONDS": "0.25"},
        ):
            with self.assertRaisesRegex(
                ValueError, "at most 3 requests per second"
            ):
                MintAuthorityWorker(
                    self.db_path,
                    self.stop_event,
                    client=_Client(),
                )


if __name__ == "__main__":
    unittest.main()
