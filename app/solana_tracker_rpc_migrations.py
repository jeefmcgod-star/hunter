import hashlib
import json
import logging
import os
import re
import sqlite3
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode

import httpx
from dotenv import load_dotenv
from websockets.sync.client import connect as websocket_connect

from app.db import (
    DB_PATH,
    connect as connect_database,
    run_write_transaction,
)
from app.pumpportal import (
    InvalidPumpMigration,
    PUMP_PROGRAM_ID,
    _pump_swap_migration_mints,
    parse_migration_event,
)


ROOT = Path(__file__).resolve().parents[1]
SPOOL_PATH = ROOT / "data" / "solana_tracker_rpc_migration_spool"
WATERMARK_PATH = ROOT / "data" / "solana_tracker_rpc_migration_watermark.json"
HTTP_ENDPOINT = "https://rpc-mainnet.solanatracker.io/"
PUBLIC_HTTP_ENDPOINT = "https://api.mainnet-beta.solana.com"
WEBSOCKET_ENDPOINT = "wss://rpc-mainnet.solanatracker.io/"
SOURCE_NAME = "solana_tracker_rpc"
MAX_RPC_RESPONSE_BYTES = 32 * 1024 * 1024
MAX_RECONNECT_BACKOFF_SECONDS = 30.0
MAX_SUPPORTED_TRANSACTION_VERSION = 1
RETRY_BASE_SECONDS = 2.0
RETRY_MAX_SECONDS = 30.0
FALLBACK_RETRY_MAX_SECONDS = 300.0
TRACKER_FALLBACK_RETRY_SECONDS = 300.0
SUBSCRIPTION_ACK_TIMEOUT_SECONDS = 15
MAX_RECONNECT_BACKFILL_SLOTS = 32
INITIAL_BACKFILL_SLOTS = 16
SUPPORTED_TRANSACTION_VERSION_PATTERN = re.compile(
    r'maxSupportedTransactionVersion"\s*:\s*(\d+)'
)
LOGGER = logging.getLogger(__name__)


class _RpcApiKeyLogFilter(logging.Filter):
    def filter(self, record):
        if record.name.startswith("httpx"):
            message = record.getMessage()
            redacted = re.sub(
                r"(?i)([?&]api_key=)[^&\s]+",
                r"\1[REDACTED]",
                message,
            )
            if redacted != message:
                record.msg = redacted
                record.args = ()
        return True


_HTTPX_LOGGER = logging.getLogger("httpx")
if not any(isinstance(item, _RpcApiKeyLogFilter) for item in _HTTPX_LOGGER.filters):
    _HTTPX_LOGGER.addFilter(_RpcApiKeyLogFilter())


class SolanaTrackerRpcUnavailable(RuntimeError):
    """A temporary Solana Tracker RPC request failure."""

    def __init__(
        self,
        message,
        *,
        rpc_code=None,
        http_status=None,
        fallback_only=False,
        required_transaction_version=None,
    ):
        super().__init__(message)
        self.rpc_code = rpc_code
        self.http_status = http_status
        self.fallback_only = fallback_only
        self.required_transaction_version = required_transaction_version


def configured_solana_tracker_rpc_api_keys():
    load_dotenv(ROOT / ".env", override=False)
    names = ("SOLANA_TRACKER_RPC_API_KEY",) + tuple(
        f"SOLANA_TRACKER_RPC_API_KEY_{slot}" for slot in range(2, 6)
    )
    keys = []
    for name in names:
        value = os.getenv(name, "").strip()
        if value and value not in keys:
            keys.append(value)
    return tuple(keys)


def solana_tracker_rpc_websocket_url(api_key):
    if not isinstance(api_key, str) or not api_key.strip():
        raise ValueError("Solana Tracker RPC API key is not configured.")
    return f"{WEBSOCKET_ENDPOINT}?{urlencode({'api_key': api_key.strip()})}"


def _migration_notification(payload):
    if not isinstance(payload, dict) or payload.get("method") != "logsNotification":
        return None
    params = payload.get("params")
    result = params.get("result") if isinstance(params, dict) else None
    value = result.get("value") if isinstance(result, dict) else None
    if not isinstance(value, dict) or value.get("err") is not None:
        return None
    signature = value.get("signature")
    logs = value.get("logs")
    if not isinstance(signature, str) or not signature.strip():
        return None
    if not isinstance(logs, list) or not any(
        isinstance(line, str)
        and line.strip().casefold() in {
            "program log: instruction: migrate",
            "program log: instruction: migratev2",
        }
        for line in logs
    ):
        return None
    context = result.get("context")
    slot = context.get("slot") if isinstance(context, dict) else None
    return {
        "signature": signature.strip(),
        "slot": slot if isinstance(slot, int) else None,
    }


def _program_log_notification(payload):
    """Extract the signature, slot, result and logs from a program log notice."""
    if not isinstance(payload, dict) or payload.get("method") != "logsNotification":
        return None
    params = payload.get("params")
    result = params.get("result") if isinstance(params, dict) else None
    value = result.get("value") if isinstance(result, dict) else None
    if not isinstance(value, dict):
        return None
    signature = value.get("signature")
    if not isinstance(signature, str) or not signature.strip():
        return None
    context = result.get("context")
    slot = context.get("slot") if isinstance(context, dict) else None
    logs = value.get("logs")
    return {
        "signature": signature.strip(),
        "slot": slot if isinstance(slot, int) and not isinstance(slot, bool) else None,
        "err": value.get("err"),
        "logs": logs if isinstance(logs, list) else [],
    }


class SolanaTrackerRpcMigrationWorker:
    def __init__(
        self,
        *,
        db_path=DB_PATH,
        stop_event=None,
        event_writer,
        api_keys=None,
        spool_path=None,
        watermark_path=None,
        watermark_db_path=None,
    ):
        self.db_path = Path(db_path)
        self.stop_event = stop_event or threading.Event()
        self.event_writer = event_writer
        self.api_keys = tuple(
            api_keys if api_keys is not None
            else configured_solana_tracker_rpc_api_keys()
        )
        self.spool_path = Path(spool_path or SPOOL_PATH)
        self.watermark_path = Path(watermark_path or WATERMARK_PATH)
        self.watermark_db_path = Path(
            watermark_db_path
            or self.watermark_path.with_suffix(".sqlite3")
        )
        self.enabled = bool(self.api_keys)
        self._closed = threading.Event()
        self._connected = threading.Event()
        self._spool_wakeup = threading.Event()
        self._lock = threading.Lock()
        self._socket = None
        self._key_index = 0
        self._last_subscription_at = 0.0
        self._start_lock = threading.Lock()
        self._reader_thread = None
        self._processor_thread = None
        self._watermark_lock = threading.Lock()
        self._backfill_lock = threading.Lock()
        self._last_backfill_slot = None

    def start(self):
        if not self.enabled:
            LOGGER.error(
                "Solana Tracker RPC migration intake is disabled; "
                "configure SOLANA_TRACKER_RPC_API_KEY or slots _2 through _5."
            )
            return
        with self._start_lock:
            if self._reader_thread is not None and self._reader_thread.is_alive():
                return
            self._processor_thread = threading.Thread(
                target=self._process_spool,
                name="solana-tracker-rpc-migration-spool",
            )
            self._reader_thread = threading.Thread(
                target=self._run_supervised,
                name="solana-tracker-rpc-migrations",
            )
            self._processor_thread.start()
            self._reader_thread.start()

    def wait_until_connected(self, timeout=None):
        deadline = (
            time.monotonic() + max(0.0, timeout)
            if timeout is not None else None
        )
        while True:
            if self._connected.is_set():
                return True
            if self._is_stopping():
                return False
            wait_seconds = 0.25
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                wait_seconds = min(wait_seconds, remaining)
            self._connected.wait(wait_seconds)

    def close(self):
        self._closed.set()
        with self._lock:
            websocket = self._socket
        if websocket is not None:
            try:
                websocket.close()
            except Exception:
                LOGGER.debug("Solana Tracker RPC WebSocket close failed.")
        self._spool_wakeup.set()
        for thread in (self._reader_thread, self._processor_thread):
            if thread is not None:
                thread.join(timeout=10)
        return all(
            thread is None or not thread.is_alive()
            for thread in (self._reader_thread, self._processor_thread)
        )

    def _is_stopping(self):
        return self._closed.is_set() or self.stop_event.is_set()

    def _next_api_key(self):
        with self._lock:
            key = self.api_keys[self._key_index % len(self.api_keys)]
            self._key_index += 1
            return key

    def _wait(self, seconds):
        deadline = time.monotonic() + seconds
        while not self._is_stopping():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return
            self._closed.wait(min(0.25, remaining))

    def _run_supervised(self):
        backoff = 1.0
        while not self._is_stopping():
            last_subscription_at = self._last_subscription_at
            try:
                self._run_connection()
                if not self._is_stopping():
                    raise ConnectionError("WebSocket connection closed.")
            except Exception as error:
                self._connected.clear()
                if self._is_stopping():
                    break
                if self._last_subscription_at > last_subscription_at:
                    backoff = 1.0
                LOGGER.warning(
                    "Solana Tracker RPC migration WebSocket disconnected "
                    "error_type=%s retry_in_seconds=%.1f",
                    type(error).__name__,
                    backoff,
                )
                self._wait(backoff)
                backoff = min(backoff * 2, MAX_RECONNECT_BACKOFF_SECONDS)

    def _run_connection(self):
        api_key = self._next_api_key()
        with websocket_connect(
            solana_tracker_rpc_websocket_url(api_key),
            open_timeout=10,
            close_timeout=2,
            ping_interval=20,
            ping_timeout=20,
            max_size=2 * 1024 * 1024,
            max_queue=256,
        ) as websocket:
            with self._lock:
                self._socket = websocket
            backfill_stop = None
            try:
                websocket.send(json.dumps({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "logsSubscribe",
                    "params": [
                        {"mentions": [PUMP_PROGRAM_ID]},
                        {"commitment": "confirmed"},
                    ],
                }))
                acknowledgement = json.loads(
                    websocket.recv(timeout=SUBSCRIPTION_ACK_TIMEOUT_SECONDS)
                )
                if not isinstance(acknowledgement, dict):
                    raise RuntimeError("Invalid logsSubscribe acknowledgement.")
                if acknowledgement.get("error") is not None:
                    error = acknowledgement["error"]
                    code = error.get("code") if isinstance(error, dict) else None
                    raise RuntimeError(
                        f"logsSubscribe returned RPC error code {code}."
                    )
                if not isinstance(acknowledgement.get("result"), int):
                    raise RuntimeError("logsSubscribe did not return a subscription ID.")
                self._connected.set()
                self._last_subscription_at = time.monotonic()
                LOGGER.info(
                    "Solana Tracker RPC migration subscription accepted "
                    "program=%s commitment=confirmed",
                    PUMP_PROGRAM_ID,
                )
                backfill_stop = threading.Event()
                backfill_thread = threading.Thread(
                    target=self._backfill_recent_slots,
                    args=(backfill_stop,),
                    name="solana-tracker-rpc-migration-backfill",
                    daemon=True,
                )
                backfill_thread.start()
                while not self._is_stopping():
                    try:
                        raw_message = websocket.recv(timeout=1)
                    except TimeoutError:
                        continue
                    self._handle_message(raw_message)
            finally:
                if backfill_stop is not None:
                    backfill_stop.set()
                self._connected.clear()
                with self._lock:
                    if self._socket is websocket:
                        self._socket = None

    def _handle_message(self, raw_message):
        try:
            payload = json.loads(raw_message)
        except (TypeError, ValueError):
            LOGGER.warning("Ignoring malformed Solana Tracker RPC log notification.")
            return
        notification = _program_log_notification(payload)
        if notification is None:
            return
        is_migration = (
            notification["err"] is None
            and any(
                isinstance(line, str)
                and line.strip().casefold() in {
                    "program log: instruction: migrate",
                    "program log: instruction: migratev2",
                }
                for line in notification["logs"]
            )
        )
        if is_migration:
            try:
                self._spool_signature(notification)
            except OSError:
                LOGGER.exception(
                    "Could not durably spool Solana Tracker migration signature=%s",
                    notification["signature"],
                )
                return
            self._spool_wakeup.set()
        if notification["slot"] is not None:
            try:
                self._advance_watermark(notification["slot"])
            except OSError:
                LOGGER.exception(
                    "Could not persist Solana Tracker RPC migration watermark "
                    "slot=%s",
                    notification["slot"],
                )

    def _read_watermark(self):
        # Keep this high-frequency cursor in a dedicated sidecar database so
        # its write locks cannot contend with Hunter's callout database.
        try:
            self.watermark_db_path.parent.mkdir(parents=True, exist_ok=True)
            db = sqlite3.connect(self.watermark_db_path, timeout=5.0)
            try:
                db.execute("PRAGMA busy_timeout=5000")
                db.execute(
                    "CREATE TABLE IF NOT EXISTS watermark ("
                    "id INTEGER PRIMARY KEY CHECK(id=1),"
                    "slot INTEGER NOT NULL,updated_at TEXT NOT NULL)"
                )
                row = db.execute(
                    "SELECT slot FROM watermark WHERE id=1"
                ).fetchone()
            finally:
                db.close()
            if row is not None:
                return row[0]
        except sqlite3.Error:
            LOGGER.exception("Could not read Solana Tracker RPC watermark database")

        # One-time migration from the former JSON sidecar.
        try:
            payload = json.loads(self.watermark_path.read_text(encoding="utf-8"))
        except (FileNotFoundError, OSError, ValueError):
            payload = None
        slot = payload.get("slot") if isinstance(payload, dict) else None
        if isinstance(slot, int) and not isinstance(slot, bool) and slot >= 0:
            self._advance_watermark(slot)
            return slot

        # Legacy installations may have only the original Hunter DB cursor.
        connection = connect_database(self.db_path)
        try:
            try:
                row = connection.execute(
                    "SELECT slot FROM solana_tracker_rpc_migration_watermark "
                    "WHERE id=1"
                ).fetchone()
            except sqlite3.OperationalError:
                row = None
        finally:
            connection.close()
        if row is None:
            return None
        self._advance_watermark(row[0])
        return row[0]

    def _advance_watermark(self, slot):
        if not isinstance(slot, int) or isinstance(slot, bool) or slot < 0:
            return
        with self._watermark_lock:
            self.watermark_db_path.parent.mkdir(parents=True, exist_ok=True)
            updated_at = datetime.now(timezone.utc).isoformat()
            db = sqlite3.connect(self.watermark_db_path, timeout=5.0)
            try:
                db.execute("PRAGMA busy_timeout=5000")
                db.execute(
                    "CREATE TABLE IF NOT EXISTS watermark ("
                    "id INTEGER PRIMARY KEY CHECK(id=1),"
                    "slot INTEGER NOT NULL,updated_at TEXT NOT NULL)"
                )
                db.execute(
                    """INSERT INTO watermark(id,slot,updated_at) VALUES(1,?,?)
                    ON CONFLICT(id) DO UPDATE SET
                        slot=excluded.slot,updated_at=excluded.updated_at
                    WHERE excluded.slot>watermark.slot""",
                    (slot, updated_at),
                )
                db.commit()
            finally:
                db.close()

    def _backfill_recent_slots(self, stop_event):
        if not self._backfill_lock.acquire(blocking=False):
            return
        try:
            current_slot = self._rpc_call({
                "jsonrpc": "2.0", "id": "migration-backfill-slot",
                "method": "getSlot", "params": [{"commitment": "confirmed"}],
            })
            if not isinstance(current_slot, int):
                raise SolanaTrackerRpcUnavailable("getSlot returned an invalid result")
            watermark = self._read_watermark()
            if watermark is None and self._last_backfill_slot is not None:
                watermark = self._last_backfill_slot
            window = (
                MAX_RECONNECT_BACKFILL_SLOTS if watermark is not None
                else INITIAL_BACKFILL_SLOTS
            )
            start_slot = max(0, (watermark + 1) if watermark is not None
                             else current_slot - window + 1)
            if current_slot < start_slot:
                return
            if current_slot - start_slot + 1 > MAX_RECONNECT_BACKFILL_SLOTS:
                skipped = current_slot - start_slot + 1 - MAX_RECONNECT_BACKFILL_SLOTS
                start_slot = current_slot - MAX_RECONNECT_BACKFILL_SLOTS + 1
                LOGGER.warning(
                    "Solana Tracker RPC migration gap exceeds bounded backfill; "
                    "older_slots_skipped=%s",
                    skipped,
                )
            slots = self._rpc_call({
                "jsonrpc": "2.0", "id": "migration-backfill-blocks",
                "method": "getBlocks",
                "params": [start_slot, current_slot, {"commitment": "confirmed"}],
            })
            if not isinstance(slots, list):
                raise SolanaTrackerRpcUnavailable("getBlocks returned an invalid result")
            recovered = 0
            for slot in slots:
                if stop_event.is_set() or self._is_stopping():
                    return
                block = self._rpc_call({
                    "jsonrpc": "2.0", "id": f"migration-backfill-{slot}",
                    "method": "getBlock",
                    "params": [slot, {
                        "encoding": "json",
                        "transactionDetails": "full",
                        "rewards": False,
                        "commitment": "confirmed",
                        "maxSupportedTransactionVersion":
                            MAX_SUPPORTED_TRANSACTION_VERSION,
                    }],
                })
                if not isinstance(block, dict):
                    raise SolanaTrackerRpcUnavailable(
                        f"getBlock returned no block for slot {slot}"
                    )
                for transaction in block.get("transactions", []):
                    meta = transaction.get("meta") if isinstance(transaction, dict) else None
                    if not isinstance(meta, dict) or meta.get("err") is not None:
                        continue
                    logs = meta.get("logMessages")
                    if not isinstance(logs, list) or not any(
                        isinstance(line, str)
                        and line.strip().casefold() in {
                            "program log: instruction: migrate",
                            "program log: instruction: migratev2",
                        }
                        for line in logs
                    ):
                        continue
                    tx = transaction.get("transaction") or {}
                    signatures = tx.get("signatures") if isinstance(tx, dict) else None
                    if not isinstance(signatures, list) or not signatures:
                        continue
                    self._spool_signature({"signature": signatures[0], "slot": slot})
                    recovered += 1
            if not stop_event.is_set() and not self._is_stopping():
                self._advance_watermark(current_slot)
                self._last_backfill_slot = max(
                    current_slot,
                    self._last_backfill_slot or current_slot,
                )
                self._spool_wakeup.set()
                LOGGER.info(
                    "Solana Tracker RPC migration gap backfill completed "
                    "start_slot=%s end_slot=%s signatures_recovered=%s",
                    start_slot, current_slot, recovered,
                )
        except Exception as error:
            LOGGER.exception("Solana Tracker RPC migration backfill failed.")
            LOGGER.warning(
                "Solana Tracker RPC migration gap backfill deferred "
                "error_type=%s reason=%s",
                type(error).__name__, str(error)[:250],
            )
        finally:
            self._backfill_lock.release()

    def _rpc_call(self, request_payload):
        try:
            return self._request_rpc_result(PUBLIC_HTTP_ENDPOINT, request_payload)
        except SolanaTrackerRpcUnavailable as public_error:
            LOGGER.warning(
                "Public RPC backfill request failed; trying configured RPC fallback "
                "method=%s reason=%s",
                request_payload.get("method"), str(public_error)[:200],
            )
        failures = []
        for endpoint in self._configured_rpc_endpoints():
            try:
                return self._request_rpc_result(endpoint, request_payload)
            except SolanaTrackerRpcUnavailable as error:
                failures.append(error.http_status or error.rpc_code or type(error).__name__)
        raise SolanaTrackerRpcUnavailable(
            f"RPC backfill failed on public and configured endpoints: {failures}",
            fallback_only=True,
        )

    def _configured_rpc_endpoints(self):
        endpoints = []
        for _ in self.api_keys:
            api_key = self._next_api_key()
            endpoints.append(f"{HTTP_ENDPOINT}?{urlencode({'api_key': api_key})}")
        return endpoints

    @staticmethod
    def _request_rpc_result(url, request_payload):
        try:
            response = httpx.post(url, json=request_payload, timeout=15)
        except httpx.HTTPError as error:
            raise SolanaTrackerRpcUnavailable(
                f"{request_payload.get('method')} request failed ({type(error).__name__})"
            ) from error
        if response.status_code < 200 or response.status_code >= 300:
            raise SolanaTrackerRpcUnavailable(
                f"{request_payload.get('method')} returned HTTP {response.status_code}",
                http_status=response.status_code,
            )
        try:
            payload = response.json()
        except ValueError as error:
            raise SolanaTrackerRpcUnavailable("RPC returned invalid JSON") from error
        if not isinstance(payload, dict):
            raise SolanaTrackerRpcUnavailable("RPC returned an invalid response")
        if payload.get("error") is not None:
            error = payload["error"]
            code = error.get("code") if isinstance(error, dict) else None
            message = error.get("message") if isinstance(error, dict) else "RPC error"
            raise SolanaTrackerRpcUnavailable(
                f"{request_payload.get('method')} RPC error {code}: {message}",
                rpc_code=code,
            )
        return payload.get("result")

    def _spool_signature(self, migration):
        signature = migration["signature"]
        filename = hashlib.sha256(signature.encode("utf-8")).hexdigest() + ".json"
        target = self.spool_path / filename
        self.spool_path.mkdir(parents=True, exist_ok=True)
        if target.exists():
            return target
        payload = {
            "version": 1,
            "signature": signature,
            "slot": migration["slot"],
            "received_at": datetime.now(timezone.utc).isoformat(),
            "attempts": 0,
            "next_attempt_at": 0.0,
        }
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=self.spool_path,
            prefix=f"{target.stem}.",
            suffix=".tmp",
            delete=False,
        ) as spool_file:
            temporary = Path(spool_file.name)
            json.dump(payload, spool_file, separators=(",", ":"), sort_keys=True)
            spool_file.flush()
            os.fsync(spool_file.fileno())
        try:
            os.replace(temporary, target)
        finally:
            if temporary.exists():
                temporary.unlink()
        return target

    def _process_spool(self):
        while not self._is_stopping():
            try:
                if self._process_next_spooled_signature():
                    continue
            except Exception:
                LOGGER.exception(
                    "Solana Tracker RPC migration spool processor failed."
                )
                self._wait(RETRY_MAX_SECONDS)
                continue
            self._spool_wakeup.wait(1)
            self._spool_wakeup.clear()

    def _process_next_spooled_signature(self):
        try:
            paths = sorted(self.spool_path.glob("*.json"))
        except OSError:
            LOGGER.exception("Solana Tracker RPC migration spool could not be listed.")
            self._wait(RETRY_BASE_SECONDS)
            return False
        now = time.time()
        for path in paths:
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                LOGGER.exception(
                    "Solana Tracker RPC migration spool entry is unreadable: %s",
                    path.name,
                )
                continue
            if (
                not isinstance(payload, dict)
                or payload.get("version") != 1
                or not isinstance(payload.get("signature"), str)
            ):
                LOGGER.error(
                    "Solana Tracker RPC migration spool entry has invalid shape: %s",
                    path.name,
                )
                continue
            next_attempt_at = payload.get("next_attempt_at", 0)
            if (
                not isinstance(next_attempt_at, (int, float))
                or isinstance(next_attempt_at, bool)
            ):
                LOGGER.error(
                    "Solana Tracker RPC migration spool entry has an invalid "
                    "retry timestamp: %s",
                    path.name,
                )
                continue
            if next_attempt_at > now:
                continue
            self._process_spooled_signature(path, payload)
            return True
        return False

    def _process_spooled_signature(self, path, payload):
        signature = payload["signature"]
        try:
            if self._already_persisted_migration(signature):
                path.unlink(missing_ok=True)
                LOGGER.info(
                    "Solana Tracker RPC migration already exists in inbox; "
                    "skipping transaction fetch signature=%s",
                    signature,
                )
                return

            verified = payload.get("verified_migration")
            verified_event = (
                {
                    "txType": "migrate",
                    "mint": verified.get("mint"),
                    "signature": signature,
                    "pool": "pump-amm",
                }
                if isinstance(verified, dict)
                else None
            )
            if parse_migration_event(verified_event) is None:
                tracker_retry_after = payload.get("tracker_retry_after", 0)
                tracker_cooldown_active = (
                    payload.get("tracker_fallback_only") is True
                    and isinstance(tracker_retry_after, (int, float))
                    and not isinstance(tracker_retry_after, bool)
                    and tracker_retry_after > time.time()
                )
                transaction = self._fetch_transaction(
                    signature,
                    fallback_only=tracker_cooldown_active,
                )
                base_mint, _quote_mint = _pump_swap_migration_mints(
                    transaction, signature
                )
                verified = {
                    "mint": base_mint,
                    "timestamp": transaction.get("blockTime"),
                }
                payload["verified_migration"] = verified
                try:
                    self._replace_spool_payload(path, payload)
                except OSError:
                    LOGGER.exception(
                        "Could not cache verified migration before persistence "
                        "signature=%s",
                        signature,
                    )
            else:
                base_mint = verified["mint"]

            connection = connect_database(self.db_path)
            try:
                inserted = self.event_writer.persist_verified_migration(
                    connection,
                    {
                        "txType": "migrate",
                        "mint": base_mint,
                        "signature": signature,
                        "pool": "pump-amm",
                        "timestamp": verified.get("timestamp"),
                        "slot": payload.get("slot"),
                    },
                    source=SOURCE_NAME,
                )
            finally:
                connection.close()
            path.unlink(missing_ok=True)
            LOGGER.info(
                "Solana Tracker RPC migration verified signature=%s mint=%s "
                "slot=%s inserted=%s",
                signature,
                base_mint,
                payload.get("slot"),
                inserted,
            )
        except InvalidPumpMigration as error:
            try:
                self._quarantine(path, payload, str(error))
            except OSError:
                LOGGER.exception(
                    "Could not quarantine invalid Solana Tracker RPC migration "
                    "signature=%s; retaining spool entry",
                    signature,
                )
                payload["attempts"] = self._next_attempt_count(payload)
                payload["next_attempt_at"] = time.time() + RETRY_MAX_SECONDS
                try:
                    self._replace_spool_payload(path, payload)
                except OSError:
                    LOGGER.exception(
                        "Could not update retry state for migration signature=%s",
                        signature,
                    )
                return
            LOGGER.warning(
                "Solana Tracker RPC migration candidate failed transaction "
                "verification signature=%s reason=%s",
                signature,
                error,
            )
        except (
            SolanaTrackerRpcUnavailable,
            OSError,
            sqlite3.Error,
            TypeError,
            ValueError,
        ) as error:
            attempts = self._next_attempt_count(payload)
            fallback_only = payload.get("tracker_fallback_only") is True or (
                isinstance(error, SolanaTrackerRpcUnavailable)
                and error.fallback_only
            )
            retry_max = (
                FALLBACK_RETRY_MAX_SECONDS if fallback_only
                else RETRY_MAX_SECONDS
            )
            delay = min(
                RETRY_BASE_SECONDS * (2 ** min(attempts - 1, 10)),
                retry_max,
            )
            payload["attempts"] = attempts
            if (
                isinstance(error, SolanaTrackerRpcUnavailable)
                and error.fallback_only
            ):
                payload["tracker_fallback_only"] = True
                payload["tracker_retry_after"] = (
                    time.time() + TRACKER_FALLBACK_RETRY_SECONDS
                )
            payload["next_attempt_at"] = time.time() + delay
            try:
                self._replace_spool_payload(path, payload)
            except OSError:
                LOGGER.exception(
                    "Could not update Solana Tracker RPC migration retry state "
                    "signature=%s",
                    signature,
                )
            LOGGER.warning(
                "Solana Tracker RPC migration verification deferred "
                "signature=%s retry_in_seconds=%.1f reason=%s",
                signature,
                delay,
                (
                    str(error)
                    if isinstance(error, SolanaTrackerRpcUnavailable)
                    else type(error).__name__
                ),
            )
        except Exception:
            LOGGER.exception(
                "Unexpected Solana Tracker RPC migration processing failure "
                "signature=%s; retaining spool entry",
                signature,
            )
            payload["attempts"] = self._next_attempt_count(payload)
            payload["next_attempt_at"] = time.time() + RETRY_MAX_SECONDS
            try:
                self._replace_spool_payload(path, payload)
            except OSError:
                LOGGER.exception(
                    "Could not update Solana Tracker RPC migration retry state "
                    "signature=%s",
                    signature,
                )

    @staticmethod
    def _next_attempt_count(payload):
        attempts = payload.get("attempts", 0)
        if (
            not isinstance(attempts, int)
            or isinstance(attempts, bool)
            or attempts < 0
        ):
            return 1
        return attempts + 1

    @staticmethod
    def _replace_spool_payload(path, payload):
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f"{path.stem}.",
            suffix=".tmp",
            delete=False,
        ) as spool_file:
            temporary = Path(spool_file.name)
            json.dump(payload, spool_file, separators=(",", ":"), sort_keys=True)
            spool_file.flush()
            os.fsync(spool_file.fileno())
        try:
            os.replace(temporary, path)
        finally:
            if temporary.exists():
                temporary.unlink()

    def _already_persisted_migration(self, signature):
        connection = connect_database(self.db_path)
        try:
            row = connection.execute(
                """SELECT signature,event_json,processing_status
                FROM pumpportal_migration_event_inbox
                WHERE event_id=? LIMIT 1""",
                (signature,),
            ).fetchone()
        finally:
            connection.close()
        if (
            row is None
            or row[0] != signature
            or row[2] == "rejected_invalid_event"
        ):
            return False
        try:
            message = json.loads(row[1])
        except (TypeError, ValueError):
            return False
        event = parse_migration_event(message)
        return event is not None and event["signature"] == signature

    def _quarantine(self, path, payload, reason):
        quarantine_path = self.spool_path / "quarantine"
        quarantine_path.mkdir(parents=True, exist_ok=True)
        payload["verification_error"] = reason
        self._replace_spool_payload(path, payload)
        os.replace(path, quarantine_path / path.name)

    def _fetch_transaction(self, signature, *, fallback_only=False):
        request_payload = {
            "jsonrpc": "2.0",
            "id": signature,
            "method": "getTransaction",
            "params": [
                signature,
                {
                    "encoding": "jsonParsed",
                    "commitment": "confirmed",
                    "maxSupportedTransactionVersion":
                        MAX_SUPPORTED_TRANSACTION_VERSION,
                },
            ],
        }
        try:
            return self._request_transaction_with_version_retry(
                PUBLIC_HTTP_ENDPOINT, request_payload
            )
        except SolanaTrackerRpcUnavailable as public_error:
            if fallback_only:
                raise
            LOGGER.warning(
                "Public getTransaction failed; trying Solana Tracker fallback "
                "signature=%s reason=%s",
                signature,
                str(public_error),
            )

        errors = []
        for _ in self.api_keys:
            api_key = self._next_api_key()
            url = f"{HTTP_ENDPOINT}?{urlencode({'api_key': api_key})}"
            try:
                return self._request_transaction_with_version_retry(
                    url,
                    request_payload,
                )
            except SolanaTrackerRpcUnavailable as error:
                if error.http_status in {401, 403, 429}:
                    errors.append(error.http_status)
                    continue
                raise SolanaTrackerRpcUnavailable(
                    "Public RPC failed and Solana Tracker fallback failed: "
                    f"{error}",
                    fallback_only=True,
                ) from error

        raise SolanaTrackerRpcUnavailable(
            "Public RPC failed and configured Solana Tracker RPC keys were "
            f"rejected; statuses={errors}",
            fallback_only=True,
        )

    @classmethod
    def _request_transaction_with_version_retry(cls, url, request_payload):
        try:
            return cls._request_transaction(url, request_payload)
        except SolanaTrackerRpcUnavailable as error:
            required_version = error.required_transaction_version
            current_version = request_payload["params"][1][
                "maxSupportedTransactionVersion"
            ]
            if (
                error.rpc_code != -32015
                or not isinstance(required_version, int)
                or required_version <= current_version
            ):
                raise
            retry_payload = dict(request_payload)
            retry_params = list(request_payload["params"])
            retry_config = dict(retry_params[1])
            retry_config["maxSupportedTransactionVersion"] = required_version
            retry_params[1] = retry_config
            retry_payload["params"] = retry_params
            LOGGER.info(
                "Retrying getTransaction with required transaction version "
                "signature=%s version=%s",
                request_payload["id"],
                required_version,
            )
            return cls._request_transaction(url, retry_payload)

    @staticmethod
    def _request_transaction(url, request_payload):
        try:
            response = httpx.post(url, json=request_payload, timeout=15)
        except httpx.HTTPError as error:
            raise SolanaTrackerRpcUnavailable(
                f"getTransaction request failed ({type(error).__name__})"
            ) from error
        if response.status_code < 200 or response.status_code >= 300:
            raise SolanaTrackerRpcUnavailable(
                f"getTransaction returned HTTP {response.status_code}",
                http_status=response.status_code,
            )
        try:
            if len(response.content) > MAX_RPC_RESPONSE_BYTES:
                raise SolanaTrackerRpcUnavailable(
                    "getTransaction response exceeded the configured size limit"
                )
            response_payload = response.json()
        except ValueError as error:
            raise SolanaTrackerRpcUnavailable(
                "getTransaction returned invalid JSON"
            ) from error
        if not isinstance(response_payload, dict):
            raise SolanaTrackerRpcUnavailable(
                "getTransaction response is not an object"
            )
        rpc_error = response_payload.get("error")
        if rpc_error is not None:
            code = rpc_error.get("code") if isinstance(rpc_error, dict) else None
            message = (
                rpc_error.get("message")
                if isinstance(rpc_error, dict)
                and isinstance(rpc_error.get("message"), str)
                else ""
            )
            version_match = SUPPORTED_TRANSACTION_VERSION_PATTERN.search(message)
            required_version = (
                int(version_match.group(1)) if version_match else None
            )
            if code in {-32005, -32004}:
                raise SolanaTrackerRpcUnavailable(
                    f"getTransaction returned temporary RPC error code {code}",
                    rpc_code=code,
                )
            raise SolanaTrackerRpcUnavailable(
                f"getTransaction returned RPC error code {code}",
                rpc_code=code,
                required_transaction_version=required_version,
            )
        transaction = response_payload.get("result")
        if transaction is None:
            raise SolanaTrackerRpcUnavailable(
                "getTransaction has not indexed the confirmed signature yet"
            )
        if not isinstance(transaction, dict):
            raise SolanaTrackerRpcUnavailable(
                "getTransaction result is not an object"
            )
        return transaction
