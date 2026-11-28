import logging
import json
import sqlite3
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

from app.db import (
    connect as connect_database,
    run_write_transaction,
)
from app.pumpportal import PUMP_AMM_PROGRAM_ID, PUMP_PROGRAM_ID
from app.solana_tracker_rpc_migrations import (
    PUBLIC_HTTP_ENDPOINT,
    SOURCE_NAME,
    SolanaTrackerRpcMigrationWorker,
    SolanaTrackerRpcUnavailable,
    _migration_notification,
    solana_tracker_rpc_websocket_url,
    _RpcApiKeyLogFilter,
)


SIGNATURE = "rpc-migration-signature"
BASE_MINT = "C2MEPrVQuWfW35J5oo4yBju2hKnrGQZDxjaLAPzwpump"
QUOTE_MINT = "Pren1FvFX6J3E4kXhJuCiAD5aDmGEb7qJRncwA8Lkhw"


class SolanaTrackerRpcMigrationTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.spool_path = Path(self.temporary_directory.name) / "spool"
        self.watermark_path = (
            Path(self.temporary_directory.name) / "legacy-watermark.json"
        )
        self.watermark_db_path = (
            Path(self.temporary_directory.name) / "watermark.sqlite3"
        )
        self.writer = _RecordingEventWriter()
        self.worker = SolanaTrackerRpcMigrationWorker(
            db_path=Path(self.temporary_directory.name) / "hunter.db",
            stop_event=threading.Event(),
            event_writer=self.writer,
            api_keys=("fixture-key",),
            spool_path=self.spool_path,
            watermark_path=self.watermark_path,
            watermark_db_path=self.watermark_db_path,
        )

    def test_watermark_uses_sqlite_and_never_moves_backwards(self):
        self.worker._advance_watermark(456)
        self.worker._advance_watermark(123)

        self.assertEqual(self.worker._read_watermark(), 456)
        self.assertTrue(self.watermark_db_path.exists())
        self.assertFalse(self.watermark_path.exists())

    def test_legacy_json_watermark_is_migrated_to_sqlite(self):
        self.watermark_path.write_text(
            json.dumps({"slot": 789}), encoding="utf-8"
        )

        self.assertEqual(self.worker._read_watermark(), 789)
        self.assertEqual(self.worker._read_watermark(), 789)
        self.assertTrue(self.watermark_db_path.exists())

    def test_only_successful_pump_migration_logs_are_selected(self):
        payload = {
            "method": "logsNotification",
            "params": {
                "result": {
                    "context": {"slot": 123},
                    "value": {
                        "signature": SIGNATURE,
                        "err": None,
                        "logs": ["Program log: Instruction: MigrateV2"],
                    },
                },
            },
        }
        self.assertEqual(
            _migration_notification(payload),
            {"signature": SIGNATURE, "slot": 123},
        )
        self.assertIsNone(_migration_notification({
            **payload,
            "params": {
                "result": {
                    "value": {
                        **payload["params"]["result"]["value"],
                        "logs": ["Program log: Instruction: Buy"],
                    },
                },
            },
        }))
        self.worker._handle_message(json.dumps({
            **payload,
            "params": {
                "result": {
                    "value": {
                        **payload["params"]["result"]["value"],
                        "logs": ["Program log: Instruction: Buy"],
                    },
                },
            },
        }))
        self.assertEqual(list(self.spool_path.glob("*.json")), [])
        self.assertIsNone(_migration_notification({
            **payload,
            "params": {
                "result": {
                    "value": {
                        **payload["params"]["result"]["value"],
                        "err": {"InstructionError": [0, "Custom"]},
                    },
                },
            },
        }))

    def test_migration_notification_is_durably_spooled_and_deduplicated(self):
        notification = {
            "method": "logsNotification",
            "params": {
                "result": {
                    "context": {"slot": 456},
                    "value": {
                        "signature": SIGNATURE,
                        "err": None,
                        "logs": ["Program log: Instruction: MigrateV2"],
                    },
                },
            },
        }
        self.worker._handle_message(json.dumps(notification))
        self.worker._handle_message(json.dumps(notification))

        spool_files = list(self.spool_path.glob("*.json"))
        self.assertEqual(len(spool_files), 1)
        payload = json.loads(spool_files[0].read_text(encoding="utf-8"))
        self.assertEqual(payload["signature"], SIGNATURE)
        self.assertEqual(payload["slot"], 456)

    def test_verified_rpc_transaction_persists_canonical_base_mint(self):
        signature = "rpc-v2-signature"
        payload = {
            "version": 1,
            "signature": signature,
            "slot": 789,
            "received_at": "2026-10-15T12:00:00+00:00",
            "attempts": 0,
            "next_attempt_at": 0,
        }
        spool_file = self.spool_path / "event.json"
        self.spool_path.mkdir(parents=True)
        spool_file.write_text(json.dumps(payload), encoding="utf-8")
        transaction = {
            "blockTime": 1_800_000_000,
            "meta": {"err": None},
            "transaction": {
                "signatures": [signature],
                "message": {
                    "instructions": [{
                        "programId": PUMP_PROGRAM_ID,
                        "data": "YQq8B6nbicx",
                        "accounts": [
                            "11111111111111111111111111111111",
                            "11111111111111111111111111111111",
                            BASE_MINT,
                            QUOTE_MINT,
                            PUMP_AMM_PROGRAM_ID,
                        ],
                    }],
                },
            },
        }

        def connect_test_database(_db_path):
            connection = sqlite3.connect(":memory:")
            connection.execute(
                """CREATE TABLE pumpportal_migration_event_inbox (
                    event_id TEXT, signature TEXT, event_json TEXT,
                    processing_status TEXT
                )"""
            )
            return connection

        with patch.object(
            self.worker, "_fetch_transaction", return_value=transaction
        ), patch(
            "app.solana_tracker_rpc_migrations.connect_database",
            side_effect=connect_test_database,
        ):
            self.worker._process_spooled_signature(spool_file, payload)

        self.assertEqual(self.writer.events[0][0]["mint"], BASE_MINT)
        self.assertEqual(self.writer.events[0][0]["pool"], "pump-amm")
        self.assertEqual(self.writer.events[0][1], SOURCE_NAME)
        self.assertFalse(spool_file.exists())

    def test_existing_valid_event_skips_paid_transaction_fetch(self):
        connection = connect_database(self.worker.db_path)
        try:
            run_write_transaction(
                connection,
                "insert_test_migration_event",
                lambda: connection.execute(
                    """INSERT INTO pumpportal_migration_event_inbox
                    (event_id,signature,mint,pool,received_at,event_json,
                     processing_status)
                    VALUES (?,?,?,?,?,?,?)""",
                    (
                        SIGNATURE,
                        SIGNATURE,
                        BASE_MINT,
                        "pump-amm",
                        "2026-10-15T12:00:00+00:00",
                        json.dumps({
                            "txType": "migrate",
                            "mint": BASE_MINT,
                            "signature": SIGNATURE,
                            "pool": "pump-amm",
                        }),
                        "pending",
                    ),
                ),
                component="test",
            )
        finally:
            connection.close()
        payload = {
            "version": 1,
            "signature": SIGNATURE,
            "slot": 123,
            "received_at": "2026-10-15T12:00:00+00:00",
            "attempts": 0,
            "next_attempt_at": 0,
        }
        spool_file = self.spool_path / "duplicate.json"
        self.spool_path.mkdir(parents=True)
        spool_file.write_text(json.dumps(payload), encoding="utf-8")

        with patch.object(self.worker, "_fetch_transaction") as fetch:
            self.worker._process_spooled_signature(spool_file, payload)

        fetch.assert_not_called()
        self.assertFalse(spool_file.exists())
        self.assertEqual(self.writer.events, [])

    def test_verified_transaction_is_cached_across_database_retry(self):
        class FailOnceWriter(_RecordingEventWriter):
            def __init__(self):
                super().__init__()
                self.calls = 0

            def persist_verified_migration(self, connection, message, *, source):
                self.calls += 1
                if self.calls == 1:
                    raise sqlite3.OperationalError("database is locked")
                return super().persist_verified_migration(
                    connection, message, source=source
                )

        self.worker.event_writer = FailOnceWriter()
        payload = {
            "version": 1,
            "signature": SIGNATURE,
            "slot": 123,
            "received_at": "2026-10-15T12:00:00+00:00",
            "attempts": 0,
            "next_attempt_at": 0,
        }
        spool_file = self.spool_path / "database-retry.json"
        self.spool_path.mkdir(parents=True)
        spool_file.write_text(json.dumps(payload), encoding="utf-8")
        transaction = _migration_transaction(SIGNATURE)

        with patch.object(
            self.worker, "_fetch_transaction", return_value=transaction
        ) as fetch:
            self.worker._process_spooled_signature(spool_file, payload)
            retained = json.loads(spool_file.read_text(encoding="utf-8"))
            self.assertEqual(retained["verified_migration"]["mint"], BASE_MINT)
            self.worker._process_spooled_signature(spool_file, retained)

        fetch.assert_called_once_with(SIGNATURE, fallback_only=False)
        self.assertFalse(spool_file.exists())
        self.assertEqual(len(self.worker.event_writer.events), 1)

    def test_temporary_rpc_failure_retains_spool_for_retry(self):
        payload = {
            "version": 1,
            "signature": SIGNATURE,
            "slot": 123,
            "received_at": "2026-10-15T12:00:00+00:00",
            "attempts": 0,
            "next_attempt_at": 0,
        }
        spool_file = self.spool_path / "event.json"
        self.spool_path.mkdir(parents=True)
        spool_file.write_text(json.dumps(payload), encoding="utf-8")
        with patch.object(
            self.worker,
            "_fetch_transaction",
            side_effect=SolanaTrackerRpcUnavailable("not indexed yet"),
        ):
            self.worker._process_spooled_signature(spool_file, payload)

        retained = json.loads(spool_file.read_text(encoding="utf-8"))
        self.assertEqual(retained["attempts"], 1)
        self.assertGreater(retained["next_attempt_at"], 0)
        self.assertEqual(self.writer.events, [])

    def test_websocket_url_encodes_rpc_key(self):
        self.assertEqual(
            solana_tracker_rpc_websocket_url("key with&reserved"),
            "wss://rpc-mainnet.solanatracker.io/?api_key=key+with%26reserved",
        )
        with self.assertRaises(ValueError):
            solana_tracker_rpc_websocket_url("")

    def test_httpx_transaction_fetch_rotates_after_http_403(self):
        worker = SolanaTrackerRpcMigrationWorker(
            stop_event=threading.Event(),
            event_writer=self.writer,
            api_keys=("first-key", "second-key"),
            spool_path=self.spool_path,
        )
        transaction = {"meta": {"err": None}}

        class FakeResponse:
            content = b'{"result":{}}'

            def __init__(self, status_code):
                self.status_code = status_code

            @staticmethod
            def json():
                return {"result": transaction}

        with patch(
            "app.solana_tracker_rpc_migrations.httpx.post",
            side_effect=[
                FakeResponse(403),
                FakeResponse(403),
                FakeResponse(200),
            ],
        ) as request:
            self.assertEqual(worker._fetch_transaction(SIGNATURE), transaction)
        self.assertEqual(request.call_count, 3)
        self.assertEqual(
            request.call_args_list[0].args[0],
            PUBLIC_HTTP_ENDPOINT,
        )
        self.assertIn("api_key=first-key", request.call_args_list[1].args[0])
        self.assertIn("api_key=second-key", request.call_args_list[2].args[0])

    def test_public_transaction_error_uses_tracker_fallback(self):
        transaction = {"meta": {"err": None}}

        class FakeResponse:
            def __init__(self, status_code, payload):
                self.status_code = status_code
                self.content = json.dumps(payload).encode("utf-8")
                self.payload = payload

            def json(self):
                return self.payload

        with patch(
            "app.solana_tracker_rpc_migrations.httpx.post",
            side_effect=[
                FakeResponse(200, {"error": {"code": -32015}}),
                FakeResponse(200, {"result": transaction}),
            ],
        ) as request:
            self.assertEqual(
                self.worker._fetch_transaction(SIGNATURE),
                transaction,
            )

        self.assertEqual(request.call_count, 2)
        self.assertEqual(
            request.call_args_list[0].args[0],
            PUBLIC_HTTP_ENDPOINT,
        )
        self.assertEqual(
            request.call_args_list[1].args[0],
            "https://rpc-mainnet.solanatracker.io/?api_key=fixture-key",
        )

    def test_public_transaction_success_avoids_tracker_request(self):
        transaction = {"meta": {"err": None}}

        class FakeResponse:
            status_code = 200
            content = b'{"result":{}}'

            @staticmethod
            def json():
                return {"result": transaction}

        with patch(
            "app.solana_tracker_rpc_migrations.httpx.post",
            return_value=FakeResponse(),
        ) as request:
            self.assertEqual(
                self.worker._fetch_transaction(SIGNATURE),
                transaction,
            )

        request.assert_called_once()
        self.assertEqual(request.call_args.args[0], PUBLIC_HTTP_ENDPOINT)

    def test_transaction_version_error_retries_once_with_required_version(self):
        transaction = {"meta": {"err": None}}

        class FakeResponse:
            def __init__(self, payload):
                self.status_code = 200
                self.content = json.dumps(payload).encode("utf-8")
                self.payload = payload

            def json(self):
                return self.payload

        with patch(
            "app.solana_tracker_rpc_migrations.httpx.post",
            side_effect=[
                FakeResponse({
                    "error": {
                        "code": -32015,
                        "message": (
                            'Please use the configuration parameter '
                            '"maxSupportedTransactionVersion": 2'
                        ),
                    },
                }),
                FakeResponse({"result": transaction}),
            ],
        ) as request:
            self.assertEqual(
                self.worker._fetch_transaction(SIGNATURE),
                transaction,
            )

        self.assertEqual(request.call_count, 2)
        first = request.call_args_list[0]
        second = request.call_args_list[1]
        self.assertEqual(first.args[0], second.args[0])
        self.assertEqual(
            first.kwargs["json"]["params"][1]["maxSupportedTransactionVersion"],
            1,
        )
        self.assertEqual(
            second.kwargs["json"]["params"][1]["maxSupportedTransactionVersion"],
            2,
        )

    def test_failed_unsupported_version_fallback_sticks_to_public_rpc(self):
        class FakeResponse:
            def __init__(self, status_code, payload):
                self.status_code = status_code
                self.content = json.dumps(payload).encode("utf-8")
                self.payload = payload

            def json(self):
                return self.payload

        payload = {
            "version": 1,
            "signature": SIGNATURE,
            "slot": 123,
            "received_at": "2026-10-15T12:00:00+00:00",
            "attempts": 0,
            "next_attempt_at": 0,
        }
        spool_file = self.spool_path / "fallback.json"
        self.spool_path.mkdir(parents=True)
        spool_file.write_text(json.dumps(payload), encoding="utf-8")

        with patch(
            "app.solana_tracker_rpc_migrations.httpx.post",
            side_effect=[
                FakeResponse(200, {"error": {"code": -32015}}),
                FakeResponse(503, {}),
            ],
        ) as request:
            self.worker._process_spooled_signature(spool_file, payload)

        retained = json.loads(spool_file.read_text(encoding="utf-8"))
        self.assertTrue(retained["tracker_fallback_only"])
        self.assertEqual(request.call_count, 2)
        with patch(
            "app.solana_tracker_rpc_migrations.httpx.post",
            return_value=FakeResponse(200, {"result": {"meta": {"err": None}}}),
        ) as retry_request:
            self.worker._fetch_transaction(
                SIGNATURE,
                fallback_only=retained["tracker_fallback_only"],
            )
        retry_request.assert_called_once()
        self.assertEqual(
            retry_request.call_args.args[0],
            PUBLIC_HTTP_ENDPOINT,
        )

    def test_httpx_request_log_redacts_rpc_api_key(self):
        record = logging.LogRecord(
            "httpx",
            logging.INFO,
            __file__,
            1,
            "HTTP Request: POST %s 200 OK",
            ("https://rpc-mainnet.solanatracker.io/?api_key=secret-value",),
            None,
        )
        self.assertTrue(_RpcApiKeyLogFilter().filter(record))
        self.assertNotIn("secret-value", record.getMessage())
        self.assertIn("api_key=[REDACTED]", record.getMessage())


class _RecordingEventWriter:
    def __init__(self):
        self.events = []

    def persist_verified_migration(self, connection, message, *, source):
        self.events.append((message, source))
        return True


def _migration_transaction(signature):
    return {
        "blockTime": 1_800_000_000,
        "meta": {"err": None},
        "transaction": {
            "signatures": [signature],
            "message": {
                "instructions": [{
                    "programId": PUMP_PROGRAM_ID,
                    "data": "YQq8B6nbicx",
                    "accounts": [
                        "11111111111111111111111111111111",
                        "11111111111111111111111111111111",
                        BASE_MINT,
                        QUOTE_MINT,
                        PUMP_AMM_PROGRAM_ID,
                    ],
                }],
            },
        },
    }


if __name__ == "__main__":
    unittest.main()
