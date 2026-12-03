import os
import hashlib
import logging
import math
import sqlite3
import threading
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import httpx
from dotenv import load_dotenv

from app.db import (
    DB_PATH,
    _schema_initialization_lock,
    is_same_database_file,
    run_write_transaction,
)


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_BASE_URL = "https://data.solanatracker.io"
DEFAULT_MAX_RESPONSE_BYTES = 8 * 1024 * 1024
MAX_CONFIGURED_RESPONSE_BYTES = 64 * 1024 * 1024
DEFAULT_MONTHLY_REQUEST_BUDGET = None
DEFAULT_MONTHLY_REQUEST_BUDGET_PER_KEY = 2_500
DEFAULT_REQUEST_INTERVAL_SECONDS = 1.0
DEFAULT_429_COOLDOWN_SECONDS = 1.0
MAX_RETRY_AFTER_SECONDS = 24 * 60 * 60
MAX_KEY_ATTEMPTS_PER_REQUEST = 4
MAX_KEY_FAILOVERS_PER_REQUEST = MAX_KEY_ATTEMPTS_PER_REQUEST - 1
MAX_TOKEN_HOLDER_PAGE_SIZE = 5000
# A request rotates through up to four distinct configured keys and ends on
# the first usable response or when its per-request attempt limit is reached.
FORBIDDEN_KEY_QUARANTINE_SECONDS = 24 * 60 * 60
_USAGE_SCHEMA_READY = set()
LOGGER = logging.getLogger(__name__)


class SolanaTrackerError(RuntimeError):
    def __init__(
        self, message, *, http_status=None, retry_after_seconds=None,
        quota_exhausted=False, provider_blocked=False, provider_message=None,
        key_failover_exhausted=False, key_quota_exhausted=False,
    ):
        super().__init__(message)
        self.http_status = http_status
        self.retry_after_seconds = retry_after_seconds
        self.quota_exhausted = bool(quota_exhausted)
        self.provider_blocked = bool(provider_blocked)
        self.provider_message = provider_message
        self.key_failover_exhausted = bool(key_failover_exhausted)
        self.key_quota_exhausted = bool(key_quota_exhausted)


def _credit_exhaustion_message(value):
    if isinstance(value, dict):
        value = " ".join(
            str(item) for key, item in value.items()
            if key.casefold() in {"error", "message", "detail", "code"}
        )
    if not isinstance(value, str):
        return False
    normalized = value.casefold().replace("_", " ").replace("-", " ")
    return any(marker in normalized for marker in (
        "credit exhausted", "credits exhausted", "out of credits",
        "credits have been exhausted", "credit limit reached",
        "credit limit exceeded",
        "monthly credits have been used", "credit usage limit",
        "insufficient credits", "not enough credits", "credit balance",
        "insufficient balance",
        "monthly quota exceeded", "quota exhausted", "quota exceeded",
        "payment required", "no credits remaining", "no credits available",
        "no credits",
    ))


def _seconds_until_monthly_budget_reset(now=None):
    """Return the delay until this client's UTC calendar-month reset."""
    now = now or datetime.now(timezone.utc)
    if now.month == 12:
        reset_at = datetime(now.year + 1, 1, 1, tzinfo=timezone.utc)
    else:
        reset_at = datetime(now.year, now.month + 1, 1, tzinfo=timezone.utc)
    return max(1.0, (reset_at - now).total_seconds())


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
    if parts == ["search"]:
        return "token_search"
    if (
        len(parts) == 4 and parts[0] == "tokens"
        and parts[2:] == ["holders", "paginated"]
    ):
        return "token_holders_paginated"
    if len(parts) == 2 and parts[0] == "tokens":
        return "token_info"
    return "other"


def configured_solana_tracker_api_keys():
    load_dotenv(ROOT / ".env", override=False)
    keys = []
    # Accept the unsuffixed key and every numbered key slot.
    numbered_names = sorted(
        (
            name for name in os.environ
            if name.startswith("SOLANA_TRACKER_API_KEY_")
            and name.rsplit("_", 1)[-1].isdigit()
        ),
        key=lambda name: int(name.rsplit("_", 1)[-1]),
    )
    names = ["SOLANA_TRACKER_API_KEY", *numbered_names]
    for name in names:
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
        requests_per_minute=None,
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
                "SOLANA_TRACKER_API_KEY or any numbered "
                "SOLANA_TRACKER_API_KEY_N slot."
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
        if is_same_database_file(self.usage_db_path, DB_PATH):
            raise ValueError(
                "The Solana Tracker usage database must use a separate file "
                "from the Hunter database."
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
        self.request_interval_seconds = float(request_interval_seconds)
        if requests_per_minute is None:
            configured_minute_limit = os.getenv(
                "SOLANA_TRACKER_REQUESTS_PER_MINUTE", ""
            ).strip()
            if configured_minute_limit:
                try:
                    requests_per_minute = int(configured_minute_limit)
                except ValueError as error:
                    raise ValueError(
                        "SOLANA_TRACKER_REQUESTS_PER_MINUTE must be a "
                        "positive integer."
                    ) from error
            else:
                requests_per_minute = max(
                    1,
                    math.floor(60.0 / self.request_interval_seconds)
                    if self.request_interval_seconds > 0 else 60,
                )
        if (
            isinstance(requests_per_minute, bool)
            or not isinstance(requests_per_minute, int)
            or requests_per_minute < 1
        ):
            raise ValueError(
                "requests_per_minute must be a positive integer."
            )
        self.requests_per_minute = requests_per_minute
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

    def _key_blocked_state(self, api_key):
        fingerprint = hashlib.sha256(api_key.encode("utf-8")).hexdigest()
        connection = self._open_usage_database()
        try:
            row = connection.execute(
                "SELECT blocked_until,last_http_status,provider_message "
                "FROM provider_key_health "
                "WHERE key_fingerprint=?",
                (fingerprint,),
            ).fetchone()
            blocked_until = float(row[0]) if row is not None else 0.0
            if blocked_until <= time.time():
                return None
            return {
                "blocked_until": blocked_until,
                "http_status": row[1],
                "provider_message": row[2],
            }
        finally:
            connection.close()

    def _record_forbidden_key(self, api_key, endpoint, response, status=403):
        fingerprint = hashlib.sha256(api_key.encode("utf-8")).hexdigest()
        provider_message = (response.text or "")[:300]
        provider_message = provider_message.replace(api_key, "[redacted]")
        blocked_until = time.time() + FORBIDDEN_KEY_QUARANTINE_SECONDS
        observed_at = datetime.now(timezone.utc).isoformat()
        connection = self._open_usage_database()
        try:
            self._write(
                connection,
                "quarantine_forbidden_api_key",
                lambda: connection.execute(
                    """INSERT INTO provider_key_health
                    (key_fingerprint,endpoint,last_http_status,provider_message,
                     blocked_until,updated_at)
                    VALUES (?,?,?,?,?,?)
                    ON CONFLICT(key_fingerprint) DO UPDATE SET
                        endpoint=excluded.endpoint,
                        last_http_status=excluded.last_http_status,
                        provider_message=excluded.provider_message,
                        blocked_until=excluded.blocked_until,
                        updated_at=excluded.updated_at""",
                    (
                        fingerprint, endpoint, status, provider_message,
                        blocked_until, observed_at,
                    ),
                ),
            )
        finally:
            connection.close()
        return blocked_until, provider_message

    def _record_credit_exhausted_key(
        self, api_key, endpoint, status, provider_message,
    ):
        fingerprint = hashlib.sha256(api_key.encode("utf-8")).hexdigest()
        provider_message = (provider_message or "")[:300].replace(
            api_key, "[redacted]"
        )
        blocked_until = time.time() + _seconds_until_monthly_budget_reset()
        observed_at = datetime.now(timezone.utc).isoformat()
        connection = self._open_usage_database()
        try:
            self._write(
                connection, "quarantine_credit_exhausted_api_key",
                lambda: connection.execute(
                    """INSERT INTO provider_key_health
                    (key_fingerprint,endpoint,last_http_status,provider_message,
                     blocked_until,updated_at) VALUES (?,?,?,?,?,?)
                    ON CONFLICT(key_fingerprint) DO UPDATE SET
                      endpoint=excluded.endpoint,
                      last_http_status=excluded.last_http_status,
                      provider_message=excluded.provider_message,
                      blocked_until=excluded.blocked_until,
                      updated_at=excluded.updated_at""",
                    (fingerprint, endpoint, status, provider_message,
                     blocked_until, observed_at),
                ),
            )
        finally:
            connection.close()
        return blocked_until, provider_message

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
                        """CREATE TABLE IF NOT EXISTS provider_request_slots (
                            request_at REAL PRIMARY KEY
                        )"""
                    )
                    connection.execute(
                        """CREATE INDEX IF NOT EXISTS idx_provider_request_slots_at
                        ON provider_request_slots(request_at)"""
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
                    connection.execute(
                        """CREATE TABLE IF NOT EXISTS provider_key_health (
                            key_fingerprint TEXT PRIMARY KEY,
                            endpoint TEXT,
                            last_http_status INTEGER,
                            provider_message TEXT,
                            blocked_until REAL NOT NULL,
                            updated_at TEXT NOT NULL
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
                    while True:
                        window_start = slot - 60.0
                        connection.execute(
                            "DELETE FROM provider_request_slots "
                            "WHERE request_at<=?",
                            (window_start,),
                        )
                        requests_in_window = connection.execute(
                            """SELECT COUNT(*) FROM provider_request_slots
                            WHERE request_at>? AND request_at<=?""",
                            (window_start, slot),
                        ).fetchone()[0]
                        if requests_in_window < self.requests_per_minute:
                            break
                        oldest = connection.execute(
                            """SELECT MIN(request_at)
                            FROM provider_request_slots
                            WHERE request_at>? AND request_at<=?""",
                            (window_start, slot),
                        ).fetchone()[0]
                        slot = max(slot, oldest + 60.0)
                    connection.execute(
                        "INSERT OR IGNORE INTO provider_request_slots "
                        "(request_at) VALUES (?)",
                        (slot,),
                    )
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
            budget_error = None

            def reserve():
                nonlocal budget_error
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
                    budget_error = (
                        "Solana Tracker monthly request budget has been reached."
                    )
                    return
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
                    budget_error = (
                        "Solana Tracker monthly request budget for an API key "
                        "has been reached."
                    )
                    return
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
            if budget_error is not None:
                raise SolanaTrackerError(
                    budget_error,
                    retry_after_seconds=_seconds_until_monthly_budget_reset(),
                    quota_exhausted=True,
                )
        finally:
            connection.close()

    def get_json(
        self, path, *, params=None, _key_failovers=0,
        _credit_failure_seen=False, _tried_key_fingerprints=(),
        _allow_key_failover=True, _fixed_api_key=None, _timeout=None,
        _response_is_usable=None,
    ):
        if not isinstance(path, str) or not path.startswith("/"):
            raise ValueError("Solana Tracker API path must start with '/'.")
        api_key = None
        budget_errors = []
        blocked_keys = []
        tried_key_fingerprints = set(_tried_key_fingerprints)
        candidates = ([_fixed_api_key] if _fixed_api_key else self.api_keys)
        for candidate_option in candidates:
            candidate = (
                candidate_option if _fixed_api_key
                else self._next_api_key()
            )
            candidate_fingerprint = hashlib.sha256(
                candidate.encode("utf-8")
            ).hexdigest()
            if candidate_fingerprint in tried_key_fingerprints:
                continue
            blocked_state = self._key_blocked_state(candidate)
            if blocked_state is not None:
                blocked_keys.append(blocked_state)
                continue
            try:
                self._reserve_monthly_request(candidate)
            except SolanaTrackerError as error:
                if not error.quota_exhausted:
                    raise
                budget_errors.append(error)
                continue
            api_key = candidate
            tried_key_fingerprints.add(candidate_fingerprint)
            break
        if api_key is None:
            retry_delays = [
                error.retry_after_seconds for error in budget_errors
                if error.retry_after_seconds is not None
            ]
            retry_delays.extend(
                max(1.0, item["blocked_until"] - time.time())
                for item in blocked_keys
            )
            if blocked_keys:
                all_keys_unavailable = (
                    len(blocked_keys) + len(budget_errors)
                    >= len(self.api_keys)
                )
                credit_failure_seen = _credit_failure_seen or any(
                    item["http_status"] == 402
                    or _credit_exhaustion_message(item["provider_message"])
                    for item in blocked_keys
                )
                raise SolanaTrackerError(
                    "No usable Solana Tracker API key remains; check key "
                    "credits, access, and the local request budget.",
                    retry_after_seconds=(
                        min(retry_delays) if retry_delays
                        else FORBIDDEN_KEY_QUARANTINE_SECONDS
                    ),
                    quota_exhausted=bool(budget_errors),
                    provider_blocked=True,
                    key_failover_exhausted=(
                        _key_failovers > 0 or all_keys_unavailable
                    ),
                    key_quota_exhausted=(
                        all_keys_unavailable and credit_failure_seen
                    ),
                )
            raise SolanaTrackerError(
                "Solana Tracker monthly request budget is exhausted for all "
                "configured API keys.",
                retry_after_seconds=max(
                    error.retry_after_seconds or 1.0
                    for error in budget_errors
                ) if budget_errors else None,
                quota_exhausted=bool(budget_errors),
                key_failover_exhausted=(
                    len(budget_errors) >= len(self.api_keys)
                ),
            ) from (budget_errors[-1] if budget_errors else None)
        endpoint = _endpoint_name(path)

        def retry_with_next_key(reason, *, credit_failure_seen=None):
            if (
                not _allow_key_failover
                or _fixed_api_key is not None
                or _key_failovers >= MAX_KEY_FAILOVERS_PER_REQUEST
                or len(tried_key_fingerprints) >= len(self.api_keys)
            ):
                return False, None
            LOGGER.warning(
                "Solana Tracker request failed; trying next configured key "
                "endpoint=%s key_fingerprint=%s tried=%s/%s "
                "configured_keys=%s reason=%s",
                endpoint,
                hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:16],
                len(tried_key_fingerprints), MAX_KEY_ATTEMPTS_PER_REQUEST,
                len(self.api_keys),
                reason,
            )
            return True, self.get_json(
                path,
                params=params,
                _key_failovers=_key_failovers + 1,
                _credit_failure_seen=(
                    _credit_failure_seen
                    if credit_failure_seen is None else credit_failure_seen
                ),
                _tried_key_fingerprints=tuple(tried_key_fingerprints),
                _allow_key_failover=_allow_key_failover,
                _fixed_api_key=_fixed_api_key,
                _timeout=_timeout,
                _response_is_usable=_response_is_usable,
            )

        self._wait_for_request_slot()
        try:
            request_kwargs = {
                "params": params,
                "headers": {"x-api-key": api_key},
            }
            if _timeout is not None:
                request_kwargs["timeout"] = _timeout
            response = self.client.get(
                f"{self.base_url}{path}", **request_kwargs,
            )
        except httpx.HTTPError as error:
            self._record_endpoint_attempt(
                endpoint, attempt_number=0, http_status=None,
            )
            self._record_endpoint_outcome(endpoint)
            retried, result = retry_with_next_key(type(error).__name__)
            if retried:
                return result
            raise SolanaTrackerError(
                "Solana Tracker request failed across configured API keys "
                f"({type(error).__name__}).",
                key_failover_exhausted=(
                    _key_failovers >= MAX_KEY_FAILOVERS_PER_REQUEST
                    or len(tried_key_fingerprints) >= len(self.api_keys)
                ),
            ) from None

        self._record_endpoint_attempt(
            endpoint, attempt_number=0, http_status=response.status_code,
        )
        if response.status_code == 429:
            retry_after = _parse_retry_after(
                response.headers.get("Retry-After")
            )
            self._record_endpoint_outcome(endpoint, failed_after_429=True)
            retried, result = retry_with_next_key("HTTP 429")
            if retried:
                return result
            self._defer_provider_requests(
                retry_after
                if retry_after is not None
                else DEFAULT_429_COOLDOWN_SECONDS
            )
            raise SolanaTrackerError(
                "Solana Tracker request failed with HTTP 429 after trying "
                "the configured API keys.",
                http_status=429,
                retry_after_seconds=retry_after,
                key_failover_exhausted=(
                    _key_failovers >= MAX_KEY_FAILOVERS_PER_REQUEST
                    or len(tried_key_fingerprints) >= len(self.api_keys)
                ),
            )
        if not 200 <= response.status_code < 300:
            blocked_until = None
            provider_message = None
            raw_message = (response.text or "")[:500]
            is_credit_error = (
                response.status_code == 402
                or _credit_exhaustion_message(raw_message)
            )
            if is_credit_error:
                blocked_until, provider_message = self._record_credit_exhausted_key(
                    api_key, endpoint, response.status_code, raw_message
                )
                self._record_endpoint_outcome(endpoint)
                LOGGER.warning(
                    "Solana Tracker key credit/quota exhausted; key quarantined "
                    "key_fingerprint=%s endpoint=%s retry_at=%s",
                    hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:16],
                    endpoint,
                    datetime.fromtimestamp(
                        blocked_until, timezone.utc
                    ).isoformat(),
                )
                retried, result = retry_with_next_key(
                    "provider credits exhausted", credit_failure_seen=True
                )
                if retried:
                    LOGGER.info(
                        "Solana Tracker key credits exhausted; switching to "
                        "the next distinct configured key endpoint=%s",
                        endpoint,
                    )
                    return result
                raise SolanaTrackerError(
                    "Solana Tracker credits were exhausted across the "
                    "configured key failover attempts.",
                    http_status=response.status_code,
                    retry_after_seconds=max(1.0, blocked_until - time.time()),
                    quota_exhausted=True,
                    provider_blocked=True,
                    provider_message=provider_message,
                    key_failover_exhausted=True,
                    key_quota_exhausted=True,
                )
            if response.status_code in {401, 403}:
                blocked_until, provider_message = self._record_forbidden_key(
                    api_key, endpoint, response, response.status_code
                )
                LOGGER.error(
                    "Solana Tracker API key quarantined after HTTP %s "
                    "key_fingerprint=%s endpoint=%s retry_at=%s "
                    "provider_message=%s",
                    response.status_code,
                    hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:16],
                    endpoint,
                    datetime.fromtimestamp(
                        blocked_until, timezone.utc
                    ).isoformat(),
                    provider_message or "unavailable",
                )
                self._record_endpoint_outcome(endpoint)
                retried, result = retry_with_next_key(
                    f"HTTP {response.status_code}"
                )
                if retried:
                    LOGGER.info(
                        "Solana Tracker key rejected; switching to the next "
                        "distinct configured key endpoint=%s",
                        endpoint,
                    )
                    return result
                raise SolanaTrackerError(
                    f"Solana Tracker API key rejected (HTTP {response.status_code}); "
                    "key failover attempts are exhausted.",
                    http_status=response.status_code,
                    retry_after_seconds=max(1.0, blocked_until - time.time()),
                    provider_blocked=True,
                    provider_message=provider_message,
                    key_failover_exhausted=True,
                    key_quota_exhausted=_credit_failure_seen,
                )
            self._record_endpoint_outcome(endpoint)
            retried, result = retry_with_next_key(
                f"HTTP {response.status_code}"
            )
            if retried:
                return result
            raise SolanaTrackerError(
                "Solana Tracker request failed across configured API keys "
                f"(HTTP {response.status_code}).",
                http_status=response.status_code,
                retry_after_seconds=(
                    max(1.0, blocked_until - time.time())
                    if blocked_until is not None else None
                ),
                provider_blocked=response.status_code == 403,
                provider_message=provider_message,
                key_failover_exhausted=(
                    _key_failovers >= MAX_KEY_FAILOVERS_PER_REQUEST
                    or len(tried_key_fingerprints) >= len(self.api_keys)
                ),
            )
        if len(response.content) > self.max_response_bytes:
            self._record_endpoint_outcome(endpoint)
            retried, result = retry_with_next_key("response exceeded size limit")
            if retried:
                return result
            raise SolanaTrackerError(
                "Solana Tracker response exceeded the configured "
                f"{self.max_response_bytes}-byte limit across configured "
                "API keys.",
                http_status=response.status_code,
                key_failover_exhausted=(
                    _key_failovers >= MAX_KEY_FAILOVERS_PER_REQUEST
                    or len(tried_key_fingerprints) >= len(self.api_keys)
                ),
            )
        try:
            payload = response.json()
        except ValueError:
            self._record_endpoint_outcome(endpoint)
            retried, result = retry_with_next_key("invalid JSON response")
            if retried:
                return result
            raise SolanaTrackerError(
                "Solana Tracker returned invalid JSON across configured "
                "API keys.",
                http_status=response.status_code,
                key_failover_exhausted=(
                    _key_failovers >= MAX_KEY_FAILOVERS_PER_REQUEST
                    or len(tried_key_fingerprints) >= len(self.api_keys)
                ),
            ) from None
        if _credit_exhaustion_message(payload):
            provider_message = str(
                payload.get("message") or payload.get("error") or payload
            )[:500] if isinstance(payload, dict) else str(payload)[:500]
            blocked_until, provider_message = self._record_credit_exhausted_key(
                api_key, endpoint, response.status_code, provider_message
            )
            self._record_endpoint_outcome(endpoint)
            LOGGER.warning(
                "Solana Tracker response reported exhausted credits; key "
                "quarantined key_fingerprint=%s endpoint=%s retry_at=%s",
                hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:16],
                endpoint,
                datetime.fromtimestamp(blocked_until, timezone.utc).isoformat(),
            )
            retried, result = retry_with_next_key(
                "provider credits exhausted", credit_failure_seen=True
            )
            if retried:
                LOGGER.info(
                    "Solana Tracker response reported exhausted credits; "
                    "switching to next distinct configured key endpoint=%s",
                    endpoint,
                )
                return result
            raise SolanaTrackerError(
                "Solana Tracker credits were exhausted across the "
                "configured key failover attempts.",
                http_status=response.status_code,
                retry_after_seconds=max(1.0, blocked_until - time.time()),
                quota_exhausted=True,
                provider_blocked=True,
                provider_message=provider_message,
                key_failover_exhausted=True,
                key_quota_exhausted=True,
            )
        if _response_is_usable is not None and not _response_is_usable(payload):
            self._record_endpoint_outcome(endpoint)
            retried, result = retry_with_next_key("response contained no usable data")
            if retried:
                return result
            raise SolanaTrackerError(
                "Solana Tracker returned no usable data after trying the "
                "configured API keys.",
                http_status=response.status_code,
                key_failover_exhausted=(
                    _key_failovers >= MAX_KEY_FAILOVERS_PER_REQUEST
                    or len(tried_key_fingerprints) >= len(self.api_keys)
                ),
            )
        self._record_endpoint_outcome(endpoint)
        return payload

    def get_latest_tokens(self, page=1):
        if isinstance(page, bool) or not isinstance(page, int) or not 1 <= page <= 10:
            raise ValueError("Solana Tracker latest-token page must be from 1 to 10.")
        payload = self.get_json(
            "/tokens/latest", params={"page": page},
            _response_is_usable=lambda value: isinstance(value, list),
        )
        if not isinstance(payload, list):
            raise SolanaTrackerError(
                "Solana Tracker latest-token response was not a list."
            )
        return payload

    def get_token_info(self, token):
        if not isinstance(token, str) or not token:
            raise ValueError("Solana Tracker token address must be a non-empty string.")
        payload = self.get_json(
            f"/tokens/{token}",
            _response_is_usable=lambda value: isinstance(value, dict),
        )
        if not isinstance(payload, dict):
            raise SolanaTrackerError(
                "Solana Tracker token-info response was not an object."
            )
        return payload

    def get_token_holders_page(self, token, *, limit=MAX_TOKEN_HOLDER_PAGE_SIZE,
                               cursor=None):
        """Fetch one cursor page from the full token-holder list."""
        if not isinstance(token, str) or not token:
            raise ValueError("Solana Tracker token address must be a non-empty string.")
        if (
            isinstance(limit, bool) or not isinstance(limit, int)
            or not 1 <= limit <= MAX_TOKEN_HOLDER_PAGE_SIZE
        ):
            raise ValueError(
                "Solana Tracker token-holder page size must be from 1 to "
                f"{MAX_TOKEN_HOLDER_PAGE_SIZE}."
            )
        if cursor is not None and (
            not isinstance(cursor, str) or not cursor.strip()
        ):
            raise ValueError(
                "Solana Tracker token-holder cursor must be a non-empty string."
            )

        def is_holder_page(value):
            return (
                isinstance(value, dict)
                and isinstance(value.get("accounts"), list)
                and isinstance(value.get("total"), int)
                and not isinstance(value.get("total"), bool)
                and value.get("total") >= 0
                and isinstance(value.get("hasMore"), bool)
                and "cursor" in value
                and (
                    value.get("cursor") is None
                    or (
                        isinstance(value.get("cursor"), str)
                        and bool(value["cursor"].strip())
                    )
                )
                and isinstance(value.get("limit"), int)
                and not isinstance(value.get("limit"), bool)
            )

        params = {"limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        payload = self.get_json(
            f"/tokens/{token}/holders/paginated",
            params=params,
            _allow_key_failover=False,
            _response_is_usable=is_holder_page,
        )
        if not is_holder_page(payload):
            raise SolanaTrackerError(
                "Solana Tracker token-holder response did not contain a valid page."
            )
        return payload

    def search_tokens(self, query, *, max_fees_total=None, limit=100):
        """Search indexed tokens, including exact-mint total-fee evidence."""
        if not isinstance(query, str) or not query.strip():
            raise ValueError("Solana Tracker search query must be non-empty.")
        if (
            isinstance(limit, bool)
            or not isinstance(limit, int)
            or not 1 <= limit <= 500
        ):
            raise ValueError("Solana Tracker search limit must be from 1 to 500.")
        params = {"query": query.strip(), "limit": limit}
        if max_fees_total is not None:
            if (
                isinstance(max_fees_total, bool)
                or not isinstance(max_fees_total, (int, float))
                or not math.isfinite(max_fees_total)
                or max_fees_total < 0
            ):
                raise ValueError(
                    "max_fees_total must be finite and non-negative."
                )
            params["maxFeesTotal"] = max_fees_total
        def has_exact_mint_fee_data(value):
            data = value.get("data") if isinstance(value, dict) else None
            if not isinstance(data, list):
                return False
            matches = [
                item for item in data
                if isinstance(item, dict) and item.get("mint") == query.strip()
            ]
            if not matches:
                return False
            for item in matches:
                fees = item.get("fees")
                total = fees.get("total") if isinstance(fees, dict) else None
                try:
                    total = float(total)
                except (TypeError, ValueError, OverflowError):
                    return False
                if not math.isfinite(total) or total < 0:
                    return False
            return True

        payload = self.get_json(
            "/search", params=params,
            _response_is_usable=has_exact_mint_fee_data,
        )
        if not isinstance(payload, dict) or not isinstance(
            payload.get("data"), list
        ):
            raise SolanaTrackerError(
                "Solana Tracker token-search response lacked a data list."
            )
        return payload

    def get_pool_stats(self, token, pool):
        """Return the provider's rolling statistics for one exact token pool."""
        if not isinstance(token, str) or not token:
            raise ValueError("Solana Tracker token address must be non-empty.")
        if not isinstance(pool, str) or not pool:
            raise ValueError("Solana Tracker pool address must be non-empty.")
        payload = self.get_json(
            f"/stats/{token}/{pool}",
            _response_is_usable=lambda value: isinstance(value, dict),
        )
        if not isinstance(payload, dict):
            raise SolanaTrackerError(
                "Solana Tracker pool-stats response was not an object."
            )
        return payload




    def close(self):
        if self._owns_client:
            self.client.close()
