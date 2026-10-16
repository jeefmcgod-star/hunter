import os
import hashlib
import math
import random
import sqlite3
import threading
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import httpx
from dotenv import load_dotenv

from app.db import _schema_initialization_lock, run_write_transaction


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_BASE_URL = "https://data.solanatracker.io"
DEFAULT_MAX_RESPONSE_BYTES = 8 * 1024 * 1024
MAX_CONFIGURED_RESPONSE_BYTES = 64 * 1024 * 1024
DEFAULT_MONTHLY_REQUEST_BUDGET = 7_500
DEFAULT_MONTHLY_REQUEST_BUDGET_PER_KEY = 2_500
DEFAULT_REQUEST_INTERVAL_SECONDS = 1.0
MAX_RETRY_AFTER_SECONDS = 24 * 60 * 60
MAX_RETRIES = 3
INITIAL_BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 30.0
_USAGE_SCHEMA_READY = set()


class SolanaTrackerError(RuntimeError):
    def __init__(
        self, message, *, http_status=None, retry_after_seconds=None
    ):
        super().__init__(message)
        self.http_status = http_status
        self.retry_after_seconds = retry_after_seconds


def _parse_retry_after(value, *, now=None):
    if not isinstance(value, str) or not value.strip():
        return None
    value = value.strip()
    try:
        seconds = float(value)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=timezone.utc)
        now = now or datetime.now(timezone.utc)
        seconds = (retry_at - now).total_seconds()
    if not math.isfinite(seconds) or seconds < 0:
        return None
    return min(seconds, MAX_RETRY_AFTER_SECONDS)


def _endpoint_name(path):
    parts = path.strip("/").split("/")
    if parts == ["tokens", "latest"]:
        return "latest_tokens"
    if len(parts) == 2 and parts[0] == "tokens":
        return "token_info"
    return "other"


def _retry_backoff_seconds(retry_number):
    ceiling = min(
        MAX_BACKOFF_SECONDS,
        INITIAL_BACKOFF_SECONDS * (2 ** max(0, retry_number)),
    )
    return random.uniform(ceiling / 2, ceiling)


def configured_solana_tracker_api_keys():
    load_dotenv(ROOT / ".env", override=False)
    keys = []
    for name in (
        "SOLANA_TRACKER_API_KEY",
        "SOLANA_TRACKER_API_KEY_2",
        "SOLANA_TRACKER_API_KEY_3",
    ):
        value = os.getenv(name, "").strip()
        if value and value not in keys:
            keys.append(value)
    return tuple(keys)


class SolanaTrackerClient:
    """Solana Tracker Data API client with thread-safe per-request key rotation."""

    def __init__(
        self,
        *,
        api_keys=None,
        base_url=None,
        client=None,
        max_response_bytes=DEFAULT_MAX_RESPONSE_BYTES,
        monthly_request_budget=DEFAULT_MONTHLY_REQUEST_BUDGET,
        monthly_request_budget_per_key=DEFAULT_MONTHLY_REQUEST_BUDGET_PER_KEY,
        request_interval_seconds=None,
        max_retries=MAX_RETRIES,
        usage_db_path=None,
    ):
        self.api_keys = tuple(
            dict.fromkeys(
                key.strip()
                for key in (
                    api_keys
                    if api_keys is not None
                    else configured_solana_tracker_api_keys()
                )
                if isinstance(key, str) and key.strip()
            )
        )
        if not self.api_keys:
            raise SolanaTrackerError(
                "No Solana Tracker API key is configured; set "
                "SOLANA_TRACKER_API_KEY and optional numbered keys."
            )
        if (
            not isinstance(max_response_bytes, int)
            or isinstance(max_response_bytes, bool)
            or not 1024 <= max_response_bytes <= MAX_CONFIGURED_RESPONSE_BYTES
        ):
            raise ValueError(
                "max_response_bytes must be between 1024 and "
                f"{MAX_CONFIGURED_RESPONSE_BYTES}."
            )
        self.base_url = (base_url or DEFAULT_BASE_URL).rstrip("/")
        self.max_response_bytes = max_response_bytes
        if monthly_request_budget is not None and (
            isinstance(monthly_request_budget, bool)
            or not isinstance(monthly_request_budget, int)
            or monthly_request_budget < 1
        ):
            raise ValueError("monthly_request_budget must be a positive integer.")
        self.monthly_request_budget = monthly_request_budget
        if monthly_request_budget_per_key is not None and (
            isinstance(monthly_request_budget_per_key, bool)
            or not isinstance(monthly_request_budget_per_key, int)
            or monthly_request_budget_per_key < 1
        ):
            raise ValueError(
                "monthly_request_budget_per_key must be a positive integer."
            )
        self.monthly_request_budget_per_key = monthly_request_budget_per_key
        self.usage_db_path = Path(
            usage_db_path or ROOT / "data" / "solana_tracker_usage.db"
        )
        if request_interval_seconds is None:
            configured_rate = os.getenv(
                "SOLANA_TRACKER_REQUESTS_PER_SECOND", ""
            ).strip()
            if configured_rate:
                try:
                    requests_per_second = float(configured_rate)
                except ValueError as error:
                    raise ValueError(
                        "SOLANA_TRACKER_REQUESTS_PER_SECOND must be a "
                        "positive number."
                    ) from error
                if (
                    not math.isfinite(requests_per_second)
                    or requests_per_second <= 0
                ):
                    raise ValueError(
                        "SOLANA_TRACKER_REQUESTS_PER_SECOND must be a "
                        "positive number."
                    )
                request_interval_seconds = 1.0 / requests_per_second
            else:
                request_interval_seconds = DEFAULT_REQUEST_INTERVAL_SECONDS
        if (
            isinstance(request_interval_seconds, bool)
            or not isinstance(request_interval_seconds, (int, float))
            or not math.isfinite(request_interval_seconds)
            or request_interval_seconds < 0
        ):
            raise ValueError(
                "request_interval_seconds must be a finite, non-negative number."
            )
        if (
            isinstance(max_retries, bool)
            or not isinstance(max_retries, int)
            or not 0 <= max_retries <= 10
        ):
            raise ValueError("max_retries must be an integer from 0 to 10.")
        self.request_interval_seconds = float(request_interval_seconds)
        self.max_retries = max_retries
        self._next_key_index = 0
        self._key_lock = threading.Lock()
        self._owns_client = client is None
        self.client = client or httpx.Client(timeout=30.0, follow_redirects=False)

    def _next_api_key(self):
        with self._key_lock:
            key = self.api_keys[self._next_key_index]
            self._next_key_index = (
                self._next_key_index + 1
            ) % len(self.api_keys)
        return key

    def _open_usage_database(self):
        self.usage_db_path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(self.usage_db_path, timeout=10)
        connection.execute("PRAGMA busy_timeout = 500")
        path_key = str(self.usage_db_path.resolve())
        if path_key not in _USAGE_SCHEMA_READY:
            with _schema_initialization_lock(self.usage_db_path):
                if path_key not in _USAGE_SCHEMA_READY:
                    connection.execute(
                        """CREATE TABLE IF NOT EXISTS provider_request_throttle (
                            id INTEGER PRIMARY KEY CHECK (id=1),
                            next_request_at REAL NOT NULL DEFAULT 0,
                            cooldown_until REAL NOT NULL DEFAULT 0
                        )"""
                    )
                    connection.execute(
                        """INSERT OR IGNORE INTO provider_request_throttle
                        (id,next_request_at,cooldown_until) VALUES (1,0,0)"""
                    )
                    connection.execute(
                        """CREATE TABLE IF NOT EXISTS provider_endpoint_metrics (
                            month TEXT NOT NULL,
                            endpoint TEXT NOT NULL,
                            request_count INTEGER NOT NULL DEFAULT 0,
                            http_attempt_count INTEGER NOT NULL DEFAULT 0,
                            http_429_count INTEGER NOT NULL DEFAULT 0,
                            retry_attempt_count INTEGER NOT NULL DEFAULT 0,
                            recovered_after_429_count INTEGER NOT NULL DEFAULT 0,
                            failed_after_429_count INTEGER NOT NULL DEFAULT 0,
                            last_http_status INTEGER,
                            updated_at TEXT NOT NULL,
                            PRIMARY KEY (month,endpoint)
                        )"""
                    )
                    connection.execute(
                        """CREATE TABLE IF NOT EXISTS monthly_usage (
                            month TEXT PRIMARY KEY,
                            request_count INTEGER NOT NULL
                        )"""
                    )
                    connection.execute(
                        """CREATE TABLE IF NOT EXISTS monthly_key_usage (
                            month TEXT NOT NULL,
                            key_fingerprint TEXT NOT NULL,
                            request_count INTEGER NOT NULL,
                            PRIMARY KEY (month,key_fingerprint)
                        )"""
                    )
                    connection.commit()
                    _USAGE_SCHEMA_READY.add(path_key)
        return connection

    @staticmethod
    def _write(connection, operation, callback):
        return run_write_transaction(
            connection, operation, callback,
            component="solana_tracker_provider",
        )

    def _wait_for_request_slot(self):
        while True:
            connection = self._open_usage_database()
            try:
                slot = 0.0

                def reserve_slot():
                    nonlocal slot
                    now = time.time()
                    row = connection.execute(
                        """SELECT next_request_at,cooldown_until
                        FROM provider_request_throttle WHERE id=1"""
                    ).fetchone()
                    slot = max(now, row[0], row[1])
                    connection.execute(
                        """UPDATE provider_request_throttle
                        SET next_request_at=? WHERE id=1""",
                        (slot + self.request_interval_seconds,),
                    )

                self._write(connection, "reserve_request_slot", reserve_slot)
            except Exception:
                raise
            finally:
                connection.close()

            delay = max(0.0, slot - time.time())
            if delay:
                time.sleep(delay)

            connection = self._open_usage_database()
            try:
                cooldown_until = connection.execute(
                    "SELECT cooldown_until FROM provider_request_throttle "
                    "WHERE id=1"
                ).fetchone()[0]
            finally:
                connection.close()
            if cooldown_until <= time.time():
                return

    def _defer_provider_requests(self, delay_seconds):
        connection = self._open_usage_database()
        try:
            def defer():
                cooldown_until = time.time() + max(0.0, delay_seconds)
                connection.execute(
                    """UPDATE provider_request_throttle
                    SET cooldown_until=MAX(cooldown_until,?) WHERE id=1""",
                    (cooldown_until,),
                )

            self._write(connection, "defer_provider_requests", defer)
        except Exception:
            raise
        finally:
            connection.close()

    def _record_endpoint_attempt(
        self, endpoint, *, attempt_number, http_status
    ):
        month = datetime.now(timezone.utc).strftime("%Y-%m")
        connection = self._open_usage_database()
        try:
            def record_attempt():
                connection.execute(
                    """INSERT INTO provider_endpoint_metrics
                    (month,endpoint,updated_at) VALUES (?,?,?)
                    ON CONFLICT(month,endpoint) DO NOTHING""",
                    (month, endpoint, datetime.now(timezone.utc).isoformat()),
                )
                connection.execute(
                    """UPDATE provider_endpoint_metrics
                    SET request_count=request_count+?,
                        http_attempt_count=http_attempt_count+1,
                        http_429_count=http_429_count+?,
                        retry_attempt_count=retry_attempt_count+?,
                        last_http_status=?,updated_at=?
                    WHERE month=? AND endpoint=?""",
                    (
                        int(attempt_number == 0), int(http_status == 429),
                        int(attempt_number > 0), http_status,
                        datetime.now(timezone.utc).isoformat(), month, endpoint,
                    ),
                )

            self._write(connection, "record_endpoint_attempt", record_attempt)
        except Exception:
            raise
        finally:
            connection.close()

    def _record_endpoint_outcome(
        self, endpoint, *, recovered_after_429=False, failed_after_429=False
    ):
        if not recovered_after_429 and not failed_after_429:
            return
        month = datetime.now(timezone.utc).strftime("%Y-%m")
        connection = self._open_usage_database()
        try:
            def record_outcome():
                connection.execute(
                    """UPDATE provider_endpoint_metrics
                    SET recovered_after_429_count=recovered_after_429_count+?,
                        failed_after_429_count=failed_after_429_count+?,
                        updated_at=?
                    WHERE month=? AND endpoint=?""",
                    (
                        int(recovered_after_429), int(failed_after_429),
                        datetime.now(timezone.utc).isoformat(), month, endpoint,
                    ),
                )

            self._write(connection, "record_endpoint_outcome", record_outcome)
        except Exception:
            raise
        finally:
            connection.close()

    def _reserve_monthly_request(self, api_key):
        if (
            self.monthly_request_budget is None
            and self.monthly_request_budget_per_key is None
        ):
            return
        month = datetime.now(timezone.utc).strftime("%Y-%m")
        key_fingerprint = hashlib.sha256(api_key.encode("utf-8")).hexdigest()
        connection = self._open_usage_database()
        try:
            def reserve():
                connection.execute(
                "INSERT OR IGNORE INTO monthly_usage(month,request_count) "
                "VALUES (?,0)",
                (month,),
                )
                current = connection.execute(
                "SELECT request_count FROM monthly_usage WHERE month=?",
                (month,),
                ).fetchone()[0]
                if (
                self.monthly_request_budget is not None
                and current >= self.monthly_request_budget
                ):
                    raise SolanaTrackerError(
                        "Solana Tracker monthly request budget has been reached."
                    )
                connection.execute(
                """INSERT OR IGNORE INTO monthly_key_usage
                (month,key_fingerprint,request_count) VALUES (?,?,0)""",
                (month, key_fingerprint),
                )
                key_current = connection.execute(
                """SELECT request_count FROM monthly_key_usage
                WHERE month=? AND key_fingerprint=?""",
                (month, key_fingerprint),
                ).fetchone()[0]
                if (
                self.monthly_request_budget_per_key is not None
                and key_current >= self.monthly_request_budget_per_key
                ):
                    raise SolanaTrackerError(
                        "Solana Tracker monthly request budget for an API key "
                        "has been reached."
                    )
                connection.execute(
                "UPDATE monthly_usage SET request_count=request_count+1 "
                "WHERE month=?",
                (month,),
                )
                connection.execute(
                """UPDATE monthly_key_usage SET request_count=request_count+1
                WHERE month=? AND key_fingerprint=?""",
                (month, key_fingerprint),
                )

            self._write(connection, "reserve_monthly_request", reserve)
        finally:
            connection.close()

    def get_json(self, path, *, params=None):
        if not isinstance(path, str) or not path.startswith("/"):
            raise ValueError("Solana Tracker API path must start with '/'.")
        api_key = None
        budget_errors = []
        for _ in self.api_keys:
            candidate = self._next_api_key()
            try:
                self._reserve_monthly_request(candidate)
            except SolanaTrackerError as error:
                if "budget" not in str(error).lower():
                    raise
                budget_errors.append(error)
                continue
            api_key = candidate
            break
        if api_key is None:
            raise SolanaTrackerError(
                "Solana Tracker monthly request budget is exhausted for all "
                "configured API keys."
            ) from (budget_errors[-1] if budget_errors else None)
        endpoint = _endpoint_name(path)
        saw_rate_limit = False
        last_status = None
        for attempt_number in range(self.max_retries + 1):
            if attempt_number:
                try:
                    self._reserve_monthly_request(api_key)
                except SolanaTrackerError:
                    self._record_endpoint_outcome(
                        endpoint, failed_after_429=saw_rate_limit
                    )
                    raise
            self._wait_for_request_slot()
            try:
                response = self.client.get(
                    f"{self.base_url}{path}",
                    params=params,
                    headers={"x-api-key": api_key},
                )
            except httpx.HTTPError as error:
                self._record_endpoint_attempt(
                    endpoint,
                    attempt_number=attempt_number,
                    http_status=None,
                )
                self._record_endpoint_outcome(
                    endpoint, failed_after_429=saw_rate_limit
                )
                raise SolanaTrackerError(
                    "Solana Tracker request failed "
                    f"({type(error).__name__})."
                ) from None

            last_status = response.status_code
            retry_after = _parse_retry_after(
                response.headers.get("Retry-After")
            )
            self._record_endpoint_attempt(
                endpoint,
                attempt_number=attempt_number,
                http_status=response.status_code,
            )
            if response.status_code == 429:
                saw_rate_limit = True
                delay = (
                    retry_after
                    if retry_after is not None
                    else _retry_backoff_seconds(attempt_number)
                )
                self._defer_provider_requests(delay)
                if attempt_number < self.max_retries:
                    continue
                self._record_endpoint_outcome(
                    endpoint, failed_after_429=True
                )
                raise SolanaTrackerError(
                    "Solana Tracker request failed (HTTP 429) after "
                    f"{self.max_retries} retries.",
                    http_status=429,
                    retry_after_seconds=retry_after,
                )
            if not 200 <= response.status_code < 300:
                self._record_endpoint_outcome(
                    endpoint, failed_after_429=saw_rate_limit
                )
                raise SolanaTrackerError(
                    "Solana Tracker request failed "
                    f"(HTTP {response.status_code}).",
                    http_status=response.status_code,
                )
            if len(response.content) > self.max_response_bytes:
                self._record_endpoint_outcome(
                    endpoint, failed_after_429=saw_rate_limit
                )
                raise SolanaTrackerError(
                    "Solana Tracker response exceeded the configured "
                    f"{self.max_response_bytes}-byte limit.",
                    http_status=response.status_code,
                )
            try:
                payload = response.json()
            except ValueError:
                self._record_endpoint_outcome(
                    endpoint, failed_after_429=saw_rate_limit
                )
                raise SolanaTrackerError(
                    "Solana Tracker returned invalid JSON.",
                    http_status=response.status_code,
                ) from None
            self._record_endpoint_outcome(
                endpoint, recovered_after_429=saw_rate_limit
            )
            return payload

        raise SolanaTrackerError(
            "Solana Tracker request failed."
            if last_status is None
            else f"Solana Tracker request failed (HTTP {last_status}).",
            http_status=last_status,
        )

    def get_latest_tokens(self, page=1):
        if isinstance(page, bool) or not isinstance(page, int) or not 1 <= page <= 10:
            raise ValueError("Solana Tracker latest-token page must be from 1 to 10.")
        payload = self.get_json("/tokens/latest", params={"page": page})
        if not isinstance(payload, list):
            raise SolanaTrackerError(
                "Solana Tracker latest-token response was not a list."
            )
        return payload

    def get_token_info(self, token):
        if not isinstance(token, str) or not token:
            raise ValueError("Solana Tracker token address must be a non-empty string.")
        payload = self.get_json(f"/tokens/{token}")
        if not isinstance(payload, dict):
            raise SolanaTrackerError(
                "Solana Tracker token-info response was not an object."
            )
        return payload




    def close(self):
        if self._owns_client:
            self.client.close()
