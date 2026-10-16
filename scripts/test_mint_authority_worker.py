import base64
import tempfile
import unittest
from pathlib import Path
from threading import Event

from app.db import connect
from app.mint_authority import MintAuthorityWorker, latest_authority_claims
from app.token_analysis import _authority_resolution
from app.token_creation import TOKEN_PROGRAM_ID
from scripts.run_discord_bot import _authority_summary


MINT = "So11111111111111111111111111111111111111112"


class _Response:
    status_code = 200

    def __init__(self, payload):
        self.payload = payload

    def json(self):
        return self.payload


class _Client:
    def __init__(self, owner=TOKEN_PROGRAM_ID):
        self.owner = owner
        self.closed = False

    def post(self, url, json):
        data = bytearray(82)
        data[44] = 6
        data[45] = 1
        payload = {
            "jsonrpc": "2.0",
            "id": json["id"],
            "result": {
                "context": {"slot": 123},
                "value": {
                    "owner": self.owner,
                    "space": len(data),
                    "data": [base64.b64encode(data).decode("ascii"), "base64"],
                },
            },
        }
        return _Response(payload)

    def close(self):
        self.closed = True


class MintAuthorityWorkerTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tempdir.name) / "hunter-test.db"
        connection = connect(self.db_path)
        connection.execute(
            "INSERT INTO candidates(mint,first_seen_at) VALUES(?,?)",
            (MINT, "2026-01-01T00:00:00+00:00"),
        )
        connection.commit()
        connection.close()
        self.stop_event = Event()

    def tearDown(self):
        self.tempdir.cleanup()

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

    def test_worker_does_not_refresh_a_fresh_verified_observation(self):
        worker = MintAuthorityWorker(
            self.db_path, self.stop_event, client=_Client()
        )
        worker.collect_once()
        connection = connect(self.db_path)
        due = worker._candidate_mints(connection)
        connection.close()
        self.assertEqual(due, [])


if __name__ == "__main__":
    unittest.main()
