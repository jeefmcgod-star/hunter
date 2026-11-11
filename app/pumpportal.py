import json
import hashlib
import logging
import os
import queue
import random
import re
import sqlite3
import socket
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote, urlencode

from dotenv import load_dotenv
from websockets.sync.client import connect as websocket_connect

from app.db import (
    DB_PATH,
    connect as connect_database,
    run_write_transaction,
)
from app.pairing import build_pairing_context
from app.token_creation import is_solana_public_key


ROOT = Path(__file__).resolve().parents[1]
ERROR_LOG_PATH = ROOT / "logs" / "pumpportal_errors.log"
EVENT_SPOOL_PATH = ROOT / "data" / "pumpportal_migration_spool"
WEBSOCKET_BASE_URL = "wss://pumpportal.fun/api/data"
MAX_EVENT_BYTES = 2 * 1024 * 1024
SUBSCRIPTION_ACK_TIMEOUT_SECONDS = 15
MAX_RECONNECT_BACKOFF_SECONDS = 10.0

LOGGER = logging.getLogger(__name__)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def pumpportal_websocket_url(api_key):
    if not isinstance(api_key, str) or not api_key.strip():
        raise ValueError("PumpPortal API key is not configured.")
    return f"{WEBSOCKET_BASE_URL}?{urlencode({'api-key': api_key.strip()})}"


KNOWN_MIGRATION_POOLS = {
    "pump-amm",
    "pump_amm",
    "pumpswap",
    "pump",
    "raydium",
    "meteora",
    "raydium-cpmm",
    "raydium-clmm",
    "orca",
    "lifinity",
}


def is_valid_migration_pool(pool):
    if not isinstance(pool, str):
        return False
    value = pool.strip()
    if not value:
        return False
    return is_solana_public_key(value) or value.lower() in KNOWN_MIGRATION_POOLS


def _migration_protocol_market(pool):
    if not isinstance(pool, str):
        return None
    value = pool.strip().casefold().replace("_", "-")
    if value in {"pump", "pump-amm", "pumpswap", "pumpfun-amm"}:
        return "pumpswap"
    if value.startswith("raydium"):
        return "raydium"
    if value == "meteora" or value.startswith("meteora-"):
        return "meteora"
    if value == "orca":
        return "orca"
    if value == "lifinity":
        return "lifinity"
    return None


def _snapshot_market_matches_protocol(actual_market, expected_market):
    actual = str(actual_market or "").strip().casefold().replace("_", "-")
    if expected_market == "pumpswap":
        return actual in {"pumpswap", "pump-amm", "pumpfun-amm"}
    if expected_market in {"raydium", "meteora"}:
        return actual == expected_market or actual.startswith(expected_market + "-")
    return actual == expected_market


def parse_migration_event(message):
    if (
        not isinstance(message, dict)
        or str(message.get("txType", "")).strip().casefold() != "migrate"
    ):
        return None
    mint = message.get("mint")
    signature = message.get("signature")
    pool = message.get("pool")
    if (
        not is_solana_public_key(mint)
        or not isinstance(signature, str)
        or not signature.strip()
        or not isinstance(pool, str)
        or not pool.strip()
    ):
        return None
    return {
        "mint": mint,
        "signature": signature.strip(),
        "pool": pool.strip(),
        "event": message,
    }


def parse_token_creation_event(message):
    if (
        not isinstance(message, dict)
        or str(message.get("txType", "")).strip().casefold() != "create"
    ):
        return None
    mint = message.get("mint")
    signature = message.get("signature")
    if (
        not is_solana_public_key(mint)
        or not isinstance(signature, str)
        or not signature.strip()
    ):
        return None
    return {"mint": mint, "signature": signature.strip(), "event": message}


def is_pumpswap_balance_warning(message):
    """Match PumpPortal's unsolicited PumpSwap funding warning narrowly."""
    if not isinstance(message, dict):
        return False
    message_type = str(message.get("type", message.get("status", ""))).lower()
    if message_type in {"error", "subscription_error", "failed"}:
        return False

    allowed_text = {
        "minimum balance not met for pumpswap websocket data",
        "pumpswap requires a minimum balance of 0.02 sol in your wallet",
    }

    def normalized(value):
        if not isinstance(value, str):
            return None
        return re.sub(r"[^a-z0-9.]+", " ", value.lower()).strip(" .")

    diagnostic_values = [
        (key, normalized(message.get(key)))
        for key in ("message", "warning", "detail", "error", "errors")
        if key in message
    ]
    # A protocol error is exempted only when its error field itself contains
    # the exact known balance warning. Extra/unrelated errors remain fatal.
    error_values = [
        value for key, value in diagnostic_values if key in {"error", "errors"}
    ]
    if any(value not in allowed_text for value in error_values):
        return False
    return any(value in allowed_text for _, value in diagnostic_values)


def classify_pumpportal_message(message):
    """Classify protocol messages before dispatching token evidence."""
    if not isinstance(message, dict):
        return "invalid"
    tx_type = str(message.get("txType", "")).strip().casefold()
    if tx_type == "migrate":
        return "migration"
    if tx_type == "create":
        return "token_creation"
    message_type = str(message.get("type", message.get("status", ""))).lower()
    if message_type in {"error", "subscription_error", "failed"}:
        return "error"
    if is_pumpswap_balance_warning(message):
        return "warning"
    if "error" in message or "errors" in message:
        return "error"
    text = str(message.get("message", "")).lower()
    if any(term in text for term in ("subscribed", "subscription successful")):
        return "subscription_confirmation"
    if message_type in {"subscribed", "subscription_confirmation"}:
        return "subscription_confirmation"
    if "warning" in message or message_type == "warning":
        return "warning"
    return "other"


def _parse_utc(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _jittered_backoff(delay, maximum):
    base_delay = min(delay, maximum)
    jitter_limit = min(base_delay * 0.25, maximum - base_delay)
    return base_delay + random.uniform(0, jitter_limit)


def _event_timestamp(message):
    for key in ("timestamp", "blockTime", "block_time"):
        value = message.get(key)
        if isinstance(value, str):
            parsed = _parse_utc(value)
            if parsed is not None:
                return parsed.isoformat()
        if (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and value > 0
        ):
            seconds = value / 1000 if value >= 1_000_000_000_000 else value
            try:
                return datetime.fromtimestamp(
                    seconds, timezone.utc
                ).isoformat()
            except (OverflowError, OSError, ValueError):
                continue
    return None


class PumpPortalMigrationWorker:
    def __init__(
        self, db_path=DB_PATH, stop_event=None, api_key=None,
    ):
        load_dotenv(ROOT / ".env", override=False)
        self.db_path = Path(db_path)
        self.stop_event = stop_event or threading.Event()
        self.api_key = (
            api_key if api_key is not None
            else os.getenv("PUMPPORTAL_API_KEY", "")
        ).strip()
        self.thread = None
        self._backoff_seconds = 2.0
        # DNS failures are often transient. Keep checking at short intervals
        # instead of letting the generic reconnect backoff grow to 60 seconds.
        self._dns_backoff_seconds = 2.0
        self._disconnected_at = None
        self._start_lock = threading.Lock()
        self.spool_path = EVENT_SPOOL_PATH
        self._persistence_queue = queue.Queue()
        self._persistence_wakeup = threading.Event()
        self._persistence_stop = threading.Event()
        self.persistence_thread = None

    @property
    def enabled(self):
        return bool(self.api_key)

    @staticmethod
    def _ensure_candidate(connection, mint, observed_at):
        columns = {
            row[1] for row in connection.execute("PRAGMA table_info(candidates)")
        }
        if {"first_seen_at", "last_pool_seen_at"}.issubset(columns):
            return connection.execute(
                """INSERT INTO candidates (mint,first_seen_at,last_pool_seen_at)
                VALUES (?,?,?) ON CONFLICT(mint) DO UPDATE SET
                    first_seen_at=COALESCE(candidates.first_seen_at,excluded.first_seen_at),
                    last_pool_seen_at=COALESCE(
                        candidates.last_pool_seen_at,excluded.last_pool_seen_at
                    )""",
                (mint, observed_at, observed_at),
            ).rowcount
        return connection.execute(
            "INSERT INTO candidates (mint) VALUES (?) ON CONFLICT(mint) DO NOTHING",
            (mint,),
        ).rowcount

    def _persist_token_creation(self, connection, message, *, received_at=None):
        event = parse_token_creation_event(message)
        event_json = json.dumps(
            message, ensure_ascii=True, separators=(",", ":"), sort_keys=True
        )
        received_at = received_at or utc_now()
        explicit_id = message.get("signature") or message.get("eventId") or message.get("id")
        event_id = (
            explicit_id.strip()
            if isinstance(explicit_id, str) and explicit_id.strip()
            else hashlib.sha256(event_json.encode("utf-8")).hexdigest()
        )
        status = "candidate_saved" if event else "rejected_invalid_event"
        reason = None if event else "Token creation mint failed validation."
        mint = event["mint"] if event else (
            message.get("mint") if isinstance(message.get("mint"), str) else ""
        )

        def persist():
            inserted = connection.execute(
                """INSERT OR IGNORE INTO pumpportal_token_creation_event_inbox
                (event_id,mint,received_at,event_json,processing_status,
                 processing_error) VALUES (?,?,?,?,?,?)""",
                (event_id, mint, received_at, event_json, status, reason),
            ).rowcount
            if not event:
                return bool(inserted)
            self._ensure_candidate(connection, mint, received_at)
            symbol = message.get("symbol")
            candidate_columns = {
                row[1] for row in connection.execute(
                    "PRAGMA table_info(candidates)"
                )
            }
            if "symbol" in candidate_columns:
                connection.execute(
                    """UPDATE candidates SET symbol=COALESCE(symbol,?)
                    WHERE mint=?""",
                    (symbol if isinstance(symbol, str) else None, mint),
                )
            connection.execute(
                """INSERT OR IGNORE INTO pumpportal_curve_tracking
                (mint,created_at,updated_at) VALUES (?,?,?)""",
                (mint, received_at, received_at),
            )
            premigration_event_id = f"pre:{event_id}"
            connection.execute(
                """INSERT OR IGNORE INTO migration_enrichment_jobs
                (event_id,mint,pool,event_received_at,created_at,updated_at)
                VALUES (?,?,NULL,?,?,?)""",
                (
                    premigration_event_id,
                    mint,
                    received_at,
                    received_at,
                    received_at,
                ),
            )
            snapshots_ready = connection.execute(
                """SELECT 1 FROM sqlite_master
                WHERE type='table' AND name='snapshots'"""
            ).fetchone() is not None
            lifecycle_columns = {
                row[1] for row in connection.execute(
                    "PRAGMA table_info(token_lifecycle_observations)"
                )
            }
            lifecycle_ready = {
                "snapshot_id", "mint", "launchpad", "status",
                "observed_at", "source", "evidence_json",
            }.issubset(lifecycle_columns)
            lifecycle_exists = (
                connection.execute(
                    """SELECT 1 FROM token_lifecycle_observations
                    WHERE mint=? AND status='PRE_MIGRATION_CONFIRMED'
                      AND source='pumpportal' AND json_valid(evidence_json)
                      AND json_extract(evidence_json,'$.event_id')=?
                    LIMIT 1""",
                    (mint, premigration_event_id),
                ).fetchone()
                if lifecycle_ready else None
            )
            if snapshots_ready and lifecycle_ready and lifecycle_exists is None:
                snapshot_columns = {
                    row[1] for row in connection.execute(
                        "PRAGMA table_info(snapshots)"
                    )
                }
                values = {
                    "mint": mint,
                    "ts": received_at,
                    "found": 0,
                    "market_source": "pumpportal_token_creation_event",
                    "market_data_status": "awaiting_market_snapshot",
                }
                columns = [name for name in values if name in snapshot_columns]
                if {"mint", "ts", "found"}.issubset(columns):
                    cursor = connection.execute(
                        f"INSERT INTO snapshots ({','.join(columns)}) "
                        f"VALUES ({','.join('?' for _ in columns)})",
                        [values[name] for name in columns],
                    )
                    snapshot_id = cursor.lastrowid
                    evidence = {
                        "pumpportal_token_creation_event": True,
                        "event_id": premigration_event_id,
                        "received_at": received_at,
                        "event": message,
                    }
                    connection.execute(
                        """INSERT INTO token_lifecycle_observations
                        (snapshot_id,mint,launchpad,status,observed_at,source,
                         evidence_json)
                        VALUES (?,?,'pump.fun','PRE_MIGRATION_CONFIRMED',?,
                                'pumpportal',?)""",
                        (
                            snapshot_id,
                            mint,
                            received_at,
                            json.dumps(
                                evidence, ensure_ascii=True,
                                separators=(",", ":"),
                            ),
                        ),
                    )
            return bool(inserted)

        saved, _ = run_write_transaction(
            connection, "persist_token_creation", persist,
            component="pumpportal", base_delay=0.05,
        )
        return saved

    def start(self):
        if not self.enabled:
            print(
                "PumpPortal stream disabled; set "
                "PUMPPORTAL_API_KEY to enable it. Pre- and post-migration "
                "eligibility gates remain fail-closed.",
                flush=True,
            )
            return
        with self._start_lock:
            if self.thread is not None and self.thread.is_alive():
                return
            self.thread = threading.Thread(
                target=self._run_supervised,
                name="pumpportal-migrations",
            )
            self.thread.start()

    def close(self):
        self.stop_event.set()
        if self.thread is not None:
            self.thread.join(timeout=10)
        return self.thread is None or not self.thread.is_alive()

    def associate_snapshots(self, connection, snapshots):
        changed, _ = run_write_transaction(
            connection, "associate_migration_events",
            lambda: self._associate_snapshots(connection, snapshots),
            component="pumpportal", base_delay=0.05,
        )
        return changed

    def _associate_snapshots(self, connection, snapshots):
        changed = False
        for snapshot in snapshots or ():
            if not isinstance(snapshot, (tuple, list)) or len(snapshot) < 2:
                continue
            snapshot_id, mint = snapshot[:2]
            if not isinstance(snapshot_id, int) or not isinstance(mint, str):
                continue
            if len(snapshot) < 3 or not isinstance(snapshot[2], str):
                continue
            snapshot_columns = {
                row[1]
                for row in connection.execute("PRAGMA table_info(snapshots)")
            }
            source_expression = (
                "market_source" if "market_source" in snapshot_columns
                else "NULL"
            )
            snapshot_row = connection.execute(
                f"SELECT ts,found,{source_expression} FROM snapshots "
                "WHERE id=? AND mint=?",
                (snapshot_id, mint),
            ).fetchone()
            if snapshot_row is None or snapshot_row[1] != 1:
                continue
            events = connection.execute(
                """SELECT event_id,signature,mint,pool,received_at,event_json
                FROM pumpportal_migration_event_inbox
                WHERE mint=? AND processing_status IN ('pending','associated')
                  AND datetime(received_at)<=datetime(?)
                ORDER BY received_at DESC,signature DESC LIMIT 50""",
                (mint, snapshot_row[0]),
            ).fetchall()
            event = next((
                candidate for candidate in events
                if self._associate_event(
                    connection, (snapshot_id, mint, snapshot[2]), candidate,
                    persist=False,
                )
            ), None)
            if event is None:
                continue
            if self._associate_event(
                connection, (snapshot_id, mint, snapshot[2]), event
            ):
                connection.execute(
                    """UPDATE pumpportal_migration_event_inbox
                    SET processing_status='associated',processed_at=?,
                        matched_snapshot_id=?,processing_error=NULL,
                        next_discovery_at=NULL,last_discovery_error=NULL
                    WHERE event_id=? AND processing_status='pending'""",
                    (utc_now(), snapshot_id, event[0]),
                )
                changed = True
        if self.reconcile_pending_events(connection):
            changed = True
        return changed

    def reconcile_pending_events(self, connection, limit=500):
        changed = False
        rows = connection.execute(
            """SELECT event_id,signature,mint,pool,received_at,event_json
            FROM pumpportal_migration_event_inbox
            WHERE processing_status='pending'
            ORDER BY received_at,event_id LIMIT ?""",
            (limit,),
        ).fetchall()
        for event in rows:
            if not isinstance(event[2], str) or not isinstance(event[3], str):
                connection.execute(
                    """UPDATE pumpportal_migration_event_inbox
                    SET processing_status='rejected_invalid_event',
                        processed_at=?,processing_error=?
                    WHERE event_id=? AND processing_status='pending'""",
                    (utc_now(), "Migration mint or pool is invalid.", event[0]),
                )
                changed = True
                continue
            try:
                parsed_event = parse_migration_event(json.loads(event[5]))
            except (TypeError, ValueError, json.JSONDecodeError):
                parsed_event = None
            if (
                parsed_event is None
                or parsed_event["mint"] != event[2]
                or parsed_event["pool"] != event[3]
                or parsed_event["signature"] != event[1]
            ):
                connection.execute(
                    """UPDATE pumpportal_migration_event_inbox
                    SET processing_status='rejected_invalid_event',
                        processed_at=?,processing_error=?
                    WHERE event_id=? AND processing_status='pending'""",
                    (utc_now(), "Stored migration event failed replay validation.", event[0]),
                )
                changed = True
                continue
            candidate_inserted = self._ensure_candidate(
                connection, event[2], event[4]
            )
            if candidate_inserted:
                changed = True
            connection.execute(
                """UPDATE pumpportal_migration_event_inbox
                SET next_discovery_at=COALESCE(next_discovery_at,received_at),
                    processing_error=CASE
                        WHEN processing_error IS NULL THEN 'waiting_for_market_snapshot'
                        ELSE processing_error END
                WHERE event_id=? AND processing_status='pending'""",
                (event[0],),
            )
            candidate = connection.execute(
                "SELECT 1 FROM candidates WHERE mint=?",
                (event[2],),
            ).fetchone()
            if candidate is None:
                continue
            if is_solana_public_key(event[3]):
                snapshot = connection.execute(
                    """SELECT id,mint,pair_address
                    FROM snapshots
                    WHERE mint=? AND pair_address=? AND found=1
                      AND datetime(ts)>=datetime(?)
                    ORDER BY datetime(ts),id LIMIT 1""",
                    (event[2], event[3], event[4]),
                ).fetchone()
            else:
                snapshot = connection.execute(
                    """SELECT id,mint,pair_address
                    FROM snapshots
                    WHERE mint=? AND found=1
                      AND datetime(ts)>=datetime(?)
                    ORDER BY datetime(ts),id LIMIT 1""",
                    (event[2], event[4]),
                ).fetchone()
            if snapshot is None:
                continue
            if self._associate_event(connection, snapshot, event):
                connection.execute(
                    """UPDATE pumpportal_migration_event_inbox
                    SET processing_status='associated',processed_at=?,
                        matched_snapshot_id=?,processing_error=NULL,
                        next_discovery_at=NULL,last_discovery_error=NULL
                    WHERE event_id=? AND processing_status='pending'""",
                    (utc_now(), snapshot[0], event[0]),
                )
                changed = True
        return changed

    @staticmethod
    def _associate_event(connection, snapshot, event, *, persist=True):
        try:
            raw_event = json.loads(event[5])
        except (TypeError, ValueError):
            return False
        parsed = parse_migration_event(raw_event)
        if (
            parsed is None
            or parsed["mint"] != snapshot[1]
            or parsed["signature"] != event[1]
        ):
            return False
        received_at = _parse_utc(event[4])
        snapshot_columns = {
            row[1] for row in connection.execute("PRAGMA table_info(snapshots)")
        }
        source_expression = (
            "market_source" if "market_source" in snapshot_columns else "NULL"
        )
        snapshot_row = connection.execute(
            f"SELECT ts,found,{source_expression} FROM snapshots "
            "WHERE id=? AND mint=?",
            (snapshot[0], snapshot[1]),
        ).fetchone()
        snapshot_time = _parse_utc(snapshot_row[0]) if snapshot_row else None
        dex_expression = "dex_id" if "dex_id" in snapshot_columns else "NULL"
        provider_market = connection.execute(
            f"SELECT {dex_expression} FROM snapshots WHERE id=? AND mint=?",
            (snapshot[0], snapshot[1]),
        ).fetchone() if snapshot_row is not None else None
        protocol_dex = _migration_protocol_market(parsed["pool"]) if parsed else None
        provider_market_matches = bool(
            provider_market is not None
            and protocol_dex
            and _snapshot_market_matches_protocol(provider_market[0], protocol_dex)
        )
        pool_matches = (
            parsed["pool"] == snapshot[2]
            if is_solana_public_key(parsed["pool"])
            else provider_market_matches
            if snapshot_row is not None
            and snapshot_row[2] == "solana_tracker"
            else is_valid_migration_pool(parsed["pool"])
        )
        if (
            snapshot_row is None
            or snapshot_row[1] != 1
            or received_at is None
            or snapshot_time is None
            or snapshot_time < received_at
            or not pool_matches
        ):
            return False
        if not persist:
            return True
        evidence = {
            "pumpportal_migration_event": True,
            "received_at": event[4],
            "event": raw_event,
        }
        connection.execute(
            """INSERT INTO token_lifecycle_observations
            (snapshot_id,mint,launchpad,status,observed_at,source,
             migration_signature,destination_pool,evidence_json,error)
            VALUES (?,?,'pump.fun','MIGRATED_CONFIRMED',?,'pumpportal',
                    ?,?,?,NULL)
            ON CONFLICT(snapshot_id) DO UPDATE SET
            mint=excluded.mint,launchpad=excluded.launchpad,
            status=excluded.status,observed_at=excluded.observed_at,
            source=excluded.source,
            migration_signature=excluded.migration_signature,
            destination_pool=excluded.destination_pool,
            evidence_json=excluded.evidence_json,error=NULL""",
            (
                snapshot[0],
                snapshot[1],
                event[4],
                event[1],
                event[3],
                json.dumps(evidence, ensure_ascii=True, separators=(",", ":")),
            ),
        )
        exclusion_columns = {
            row[1]
            for row in connection.execute(
                "PRAGMA table_info(candidate_tracking_exclusions)"
            )
        }
        if "exclusion_type" in exclusion_columns:
            connection.execute(
                """DELETE FROM candidate_tracking_exclusions
                WHERE mint=? AND exclusion_type='below_market_cap'""",
                (snapshot[1],),
            )
        recheck_queued_at = datetime.now(timezone.utc)
        connection.execute(
            """INSERT INTO callout_snapshot_rechecks
            (snapshot_id,mint,reason,created_at,attempts,next_attempt_at,last_error)
            VALUES (?,?,?, ?,0,NULL,NULL)
            ON CONFLICT(snapshot_id) DO UPDATE SET
                mint=excluded.mint,reason=excluded.reason,
                created_at=excluded.created_at,next_attempt_at=NULL,
                last_error=NULL""",
            (
                snapshot[0], snapshot[1], "pumpportal_migration_evidence",
                recheck_queued_at.isoformat(),
            ),
        )
        if received_at is not None:
            LOGGER.info(
                "PumpPortal migration recheck queued mint=%s snapshot_id=%s "
                "event_to_recheck_ms=%.1f",
                snapshot[1],
                snapshot[0],
                max(0.0, (recheck_queued_at - received_at).total_seconds() * 1000),
            )
        return True

    def _persist_event(self, connection, message, *, received_at=None):
        if (
            not isinstance(message, dict)
            or str(message.get("txType", "")).strip().casefold() != "migrate"
        ):
            return False
        event = parse_migration_event(message)
        received_at = received_at or utc_now()
        event_json = json.dumps(
            message, ensure_ascii=True, separators=(",", ":"), sort_keys=True
        )
        valid = event is not None
        signature = (
            event["signature"]
            if valid
            else message.get("signature").strip()
            if isinstance(message.get("signature"), str)
            and message.get("signature").strip()
            else None
        )
        explicit_id = message.get("eventId") or message.get("id")
        event_id = signature or (
            explicit_id.strip()
            if isinstance(explicit_id, str) and explicit_id.strip()
            else None
        )
        if not isinstance(event_id, str) or not event_id.strip():
            event_id = hashlib.sha256(event_json.encode("utf-8")).hexdigest()
        mint = event["mint"] if valid else (
            message.get("mint") if isinstance(message.get("mint"), str) else None
        )
        pool = event["pool"] if valid else (
            message.get("pool") if isinstance(message.get("pool"), str) else None
        )

        def persist():
            cursor = connection.execute(
                """INSERT OR IGNORE INTO pumpportal_migration_event_inbox
                (event_id,signature,mint,pool,event_timestamp,received_at,
                 event_json,processing_status,processing_error,next_discovery_at)
                VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (
                    event_id, signature, mint, pool, _event_timestamp(message),
                    received_at, event_json,
                    "pending" if valid else "rejected_invalid_event",
                    "waiting_for_market_snapshot" if valid else
                    "Migration event failed mint, signature, or pool validation.",
                    received_at if valid else None,
                ),
            )
            if valid:
                self._ensure_candidate(connection, mint, received_at)
                connection.execute(
                    """UPDATE pumpportal_curve_tracking
                    SET migration_seen=1,unsubscribed_at=COALESCE(
                        unsubscribed_at,?),updated_at=?
                    WHERE mint=?""",
                    (received_at, received_at, mint),
                )
                connection.execute(
                    """INSERT OR IGNORE INTO migration_enrichment_jobs
                    (event_id,mint,pool,event_received_at,created_at,updated_at)
                    VALUES (?,?,?,?,?,?)""",
                    (event_id, mint, pool, received_at, received_at, received_at),
                )
                # Keep an attribution row available for provider observations
                # even if the migration arrives before Hunter's first market
                # snapshot. It remains found=0 and cannot be used for a callout.
                snapshots_ready = connection.execute(
                    """SELECT 1 FROM sqlite_master
                    WHERE type='table' AND name='snapshots'"""
                ).fetchone() is not None
                if snapshots_ready and connection.execute(
                    "SELECT 1 FROM snapshots WHERE mint=? LIMIT 1", (mint,)
                ).fetchone() is None:
                    snapshot_columns = {
                        row[1]
                        for row in connection.execute(
                            "PRAGMA table_info(snapshots)"
                        )
                    }
                    values = {
                        "mint": mint,
                        "ts": received_at,
                        "found": 0,
                        "market_source": "pumpportal_migration_event",
                        "market_data_status": "awaiting_market_snapshot",
                        "market_coverage_json": json.dumps({
                            "provider": "pumpportal",
                            "migration_event_id": event_id,
                            "market_data": "not_received",
                        }, separators=(",", ":")),
                    }
                    columns = [
                        name for name in values if name in snapshot_columns
                    ]
                    if {"mint", "ts", "found"}.issubset(columns):
                        connection.execute(
                            f"INSERT INTO snapshots ({','.join(columns)}) "
                            f"VALUES ({','.join('?' for _ in columns)})",
                            [values[name] for name in columns],
                        )
            return bool(cursor.rowcount)

        inserted, _ = run_write_transaction(
            connection, "persist_migration_event", persist,
            component="pumpportal", max_attempts=5, base_delay=0.1,
        )
        if inserted:
            return True
        existing = connection.execute(
            """SELECT signature,mint,pool FROM pumpportal_migration_event_inbox
            WHERE event_id=?""",
            (event_id,),
        ).fetchone()
        if existing is not None and (
            existing[0], existing[1], existing[2]
        ) != (
            signature,
            mint,
            pool,
        ):
            self._log_error(
                "PumpPortal reused an event identifier for "
                "different event data."
            )
        return False

    def _spool_event(self, message, *, received_at=None):
        """Durably stage a PumpPortal event until SQLite commits it."""
        received_at = received_at or utc_now()
        event_payload = json.dumps(
            message, ensure_ascii=True, separators=(",", ":"), sort_keys=True
        )
        payload = json.dumps(
            {
                "_hunter_event_spool_version": 1,
                "received_at": received_at,
                "event": message,
            },
            ensure_ascii=True,
            separators=(",", ":"),
            sort_keys=True,
        )
        event = parse_migration_event(message)
        identifier = (
            event["signature"] if event else
            str(message.get("signature") or message.get("eventId") or message.get("id") or
                hashlib.sha256(event_payload.encode("utf-8")).hexdigest())
        )
        filename = hashlib.sha256(identifier.encode("utf-8")).hexdigest() + ".json"
        self.spool_path.mkdir(parents=True, exist_ok=True)
        target = self.spool_path / filename
        if target.exists():
            try:
                with target.open("r", encoding="utf-8") as spool_file:
                    existing = json.load(spool_file)
                if (
                    isinstance(existing, dict)
                    and existing.get("_hunter_event_spool_version") == 1
                ):
                    existing = existing.get("event")
                if existing != message:
                    raise RuntimeError(
                        "PumpPortal spool identifier collision; existing event retained."
                    )
            except (OSError, ValueError) as error:
                raise RuntimeError(
                    "PumpPortal spool file is unreadable; existing event retained."
                ) from error
            return target
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=self.spool_path,
            prefix=f"{target.stem}.", suffix=".tmp", delete=False,
        ) as spool_file:
            temporary = Path(spool_file.name)
            spool_file.write(payload)
            spool_file.flush()
            os.fsync(spool_file.fileno())
        try:
            os.replace(temporary, target)
        finally:
            if temporary.exists():
                temporary.unlink()
        return target

    def _recover_interrupted_spool_writes(self):
        try:
            paths = sorted(self.spool_path.glob("*.tmp"))
        except OSError:
            LOGGER.exception("PumpPortal temporary spool files could not be listed.")
            return
        for path in paths:
            try:
                with path.open("r", encoding="utf-8") as spool_file:
                    payload = json.load(spool_file)
                received_at = None
                if (
                    isinstance(payload, dict)
                    and payload.get("_hunter_event_spool_version") == 1
                ):
                    message = payload.get("event")
                    received_at = payload.get("received_at")
                else:
                    message = payload
                if (
                    not isinstance(message, dict)
                    or str(message.get("txType", "")).strip().casefold()
                    not in {"migrate", "create"}
                ):
                    raise ValueError("Temporary spool file has an unsupported event.")
                self._spool_event(message, received_at=received_at)
            except (OSError, ValueError, RuntimeError):
                LOGGER.exception(
                    "PumpPortal interrupted spool write could not be recovered; "
                    "retaining %s",
                    path,
                )
                continue
            self._remove_spooled_event(path)

    def _replay_spooled_events(self, connection):
        """Replay spool files and remove each only after its DB commit."""
        try:
            paths = list(self.spool_path.glob("*.json"))

            def spool_order(path):
                try:
                    with path.open("r", encoding="utf-8") as spool_file:
                        payload = json.load(spool_file)
                    received_at = (
                        payload.get("received_at")
                        if isinstance(payload, dict)
                        and payload.get("_hunter_event_spool_version") == 1
                        else None
                    )
                    parsed_at = _parse_utc(received_at)
                except (OSError, ValueError):
                    parsed_at = None
                return (
                    parsed_at.timestamp() if parsed_at is not None else float("inf"),
                    path.name,
                )

            paths.sort(key=spool_order)
        except OSError:
            LOGGER.exception("PumpPortal event spool could not be listed.")
            return
        for path in paths:
            try:
                with path.open("r", encoding="utf-8") as spool_file:
                    payload = json.load(spool_file)
                received_at = None
                if (
                    isinstance(payload, dict)
                    and payload.get("_hunter_event_spool_version") == 1
                ):
                    message = payload.get("event")
                    received_at = payload.get("received_at")
                else:
                    # Keep compatibility with migration spool files written by
                    # earlier Hunter versions.
                    message = payload
                if (
                    isinstance(message, dict)
                    and str(message.get("txType", "")).strip().casefold()
                    == "migrate"
                ):
                    inserted = self._persist_event(
                        connection, message, received_at=received_at
                    )
                    self._reconcile_received_migrations(connection)
                    event = parse_migration_event(message)
                    if event is not None and inserted:
                        LOGGER.info(
                            "PumpPortal migration durably recorded mint=%s "
                            "signature=%s pool=%s",
                            event["mint"], event["signature"], event["pool"],
                        )
                elif (
                    isinstance(message, dict)
                    and str(message.get("txType", "")).strip().casefold()
                    == "create"
                ):
                    inserted = self._persist_token_creation(
                        connection, message, received_at=received_at
                    )
                    event = parse_token_creation_event(message)
                    if event is not None and inserted:
                        LOGGER.info(
                            "PumpPortal token creation durably recorded "
                            "mint=%s",
                            event["mint"],
                        )
                else:
                    raise ValueError("PumpPortal spool contains an invalid event.")
            except (OSError, ValueError, sqlite3.Error):
                LOGGER.exception(
                    "PumpPortal spooled event replay failed; retaining %s", path
                )
                continue
            self._remove_spooled_event(path)

    def _reconcile_received_migrations(self, connection):
        """Associate already persisted market snapshots as soon as a migration arrives."""
        required_tables = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        if not {
            "snapshots",
            "candidates",
            "token_lifecycle_observations",
            "callout_snapshot_rechecks",
        }.issubset(required_tables):
            # A partially bootstrapped or legacy database can still durably
            # store the event; the collector's normal reconciliation will
            # process it after the remaining schema is initialized.
            return False
        changed, _ = run_write_transaction(
            connection,
            "reconcile_received_migration_events",
            lambda: self.reconcile_pending_events(connection),
            component="pumpportal",
            max_attempts=3,
            base_delay=0.05,
        )
        return changed

    def _remove_spooled_event(self, path):
        try:
            path.unlink(missing_ok=True)
        except OSError:
            LOGGER.exception(
                "PumpPortal event committed but its spool file could not be removed: %s",
                path,
            )

    def _persist_received_event(self, connection, message):
        received_at = utc_now()
        spool_file = self._spool_event(message, received_at=received_at)
        inserted = self._persist_event(
            connection, message, received_at=received_at
        )
        if parse_migration_event(message) is not None:
            # The socket is independent of the collector's 15-second poll.
            # Reconcile against snapshots already in SQLite now; snapshots
            # that arrive later are still handled by associate_snapshots().
            self._reconcile_received_migrations(connection)
        self._remove_spooled_event(spool_file)
        event = parse_migration_event(message)
        if event is None:
            LOGGER.warning(
                "PumpPortal migration-shaped message failed validation and was quarantined."
            )
        elif inserted:
            LOGGER.info(
                "PumpPortal migration durably recorded mint=%s signature=%s pool=%s",
                event["mint"], event["signature"], event["pool"],
            )
        else:
            LOGGER.debug(
                "PumpPortal migration already recorded mint=%s signature=%s",
                event["mint"], event["signature"],
            )
        return inserted

    def _queue_received_event(self, message):
        self._spool_event(message)
        self._persistence_wakeup.set()

    def _queue_received_token_creation(self, connection, message):
        self._queue_received_event(message)
        event = parse_token_creation_event(message)
        if event is not None:
            LOGGER.info(
                "PumpPortal token creation durably spooled mint=%s",
                event["mint"],
            )
        return event is not None

    def _queue_connection_event(self, event_type, error=None):
        self._persistence_queue.put((event_type, error))
        self._persistence_wakeup.set()

    def _persist_spooled_events(self):
        connection = None
        try:
            while True:
                stopping = self._persistence_stop.is_set()
                if connection is None:
                    try:
                        connection = connect_database(self.db_path)
                        connection.row_factory = sqlite3.Row
                    except Exception:
                        LOGGER.exception(
                            "PumpPortal persistence worker could not open the database."
                        )
                        if stopping:
                            return
                        self._persistence_wakeup.wait(1)
                        self._persistence_wakeup.clear()
                        continue

                try:
                    self._replay_spooled_events(connection)
                    while True:
                        try:
                            event_type, error = self._persistence_queue.get_nowait()
                        except queue.Empty:
                            break
                        try:
                            self._record_connection_event(
                                connection, event_type, error
                            )
                        except sqlite3.Error:
                            LOGGER.exception(
                                "PumpPortal connection telemetry write failed."
                            )
                            if connection.in_transaction:
                                connection.rollback()
                            self._persistence_queue.put((event_type, error))
                            break
                except Exception:
                    LOGGER.exception(
                        "PumpPortal persistence pass failed; queued events retained."
                    )

                if stopping:
                    break
                self._persistence_wakeup.wait(1)
                self._persistence_wakeup.clear()
        finally:
            if connection is not None:
                connection.close()

    def _record_connection_event(
        self, connection, event_type, error=None,
    ):
        def persist():
            connection.execute(
                """INSERT INTO pumpportal_connection_events
                (event_type,occurred_at,error_type,error_text)
                VALUES (?,?,?,?)""",
                (
                    event_type, utc_now(),
                    type(error).__name__ if error is not None else None,
                    self._redact(error) if error is not None else None,
                ),
            )

        run_write_transaction(
            connection, "record_connection_event", persist,
            component="pumpportal", base_delay=0.05,
        )

    @staticmethod
    def _subscription_name(message):
        text = " ".join(
            str(message.get(key, ""))
            for key in ("message", "subscription", "method", "type")
        ).lower()
        if "migration" in text or "migrate" in text:
            return "subscribeMigration"
        if "new token" in text or "token creation" in text:
            return "subscribeNewToken"
        return None

    def _run_supervised(self):
        delay = 2.0
        while not self.stop_event.is_set():
            self._run()
            if self.stop_event.is_set():
                break
            retry_after = _jittered_backoff(
                delay, MAX_RECONNECT_BACKOFF_SECONDS
            )
            LOGGER.error(
                "PumpPortal stream worker exited unexpectedly; "
                "restarting in %.1fs.",
                retry_after,
            )
            self.stop_event.wait(retry_after)
            delay = min(delay * 2, MAX_RECONNECT_BACKOFF_SECONDS)

    def _run(self):
        self._recover_interrupted_spool_writes()
        self._persistence_stop.clear()
        connection = None
        self.persistence_thread = threading.Thread(
            target=self._persist_spooled_events,
            name="pumpportal-event-persistence",
            daemon=True,
        )
        try:
            connection = connect_database(self.db_path)
            connection.row_factory = sqlite3.Row
            self.persistence_thread.start()
            while not self.stop_event.is_set():
                try:
                    uri = pumpportal_websocket_url(self.api_key)
                    with websocket_connect(
                        uri,
                        # TLS and WebSocket handshakes timed out during the
                        # observed provider/network interruptions; allow a
                        # transiently slow handshake to complete before retry.
                        open_timeout=30,
                        close_timeout=10,
                        ping_interval=20,
                        # Allow short provider/network stalls before tearing
                        # down the event feed and creating a blind interval.
                        ping_timeout=60,
                        max_size=MAX_EVENT_BYTES,
                    ) as websocket:
                        subscriptions = (
                            "subscribeMigration",
                            "subscribeNewToken",
                        )
                        websocket.send(json.dumps({"method": "subscribeMigration"}))
                        websocket.send(json.dumps({"method": "subscribeNewToken"}))
                        subscription_started = time.monotonic()
                        acknowledged = set()
                        connected_recorded = False
                        while not self.stop_event.is_set():
                            try:
                                raw_message = websocket.recv(timeout=1)
                            except TimeoutError:
                                if (
                                    not connected_recorded
                                    and time.monotonic() - subscription_started
                                    >= SUBSCRIPTION_ACK_TIMEOUT_SECONDS
                                ):
                                    raise RuntimeError(
                                        "PumpPortal required subscriptions were "
                                        "not acknowledged before the timeout."
                                    )
                                continue
                            try:
                                message = json.loads(raw_message)
                            except (TypeError, ValueError):
                                self._log_error(
                                    "PumpPortal sent invalid JSON; message ignored."
                                )
                                continue
                            category = classify_pumpportal_message(message)
                            if category == "warning":
                                warning = message.get("message") or message.get("warning") or message
                                if is_pumpswap_balance_warning(message):
                                    LOGGER.debug(
                                        "Ignoring unsolicited PumpSwap warning: %s",
                                        warning,
                                    )
                                else:
                                    LOGGER.warning(
                                        "PumpPortal nonfatal warning: %s", warning
                                    )
                                    self._log_error(
                                        f"PumpPortal warning (nonfatal): {warning}"
                                    )
                                continue
                            if category == "error":
                                raise RuntimeError(
                                    "PumpPortal subscription/protocol error: "
                                    + str(message.get("error", message.get("message", message)))
                                )
                            if category == "subscription_confirmation":
                                name = self._subscription_name(message)
                                if name is None:
                                    # The API's generic success response is ordered
                                    # after our subscription sends. Attribute it to
                                    # the first still-unacknowledged stream.
                                    name = next((
                                        item for item in subscriptions
                                        if item not in acknowledged
                                    ), None)
                                if name is not None:
                                    acknowledged.add(name)
                                    LOGGER.info("PumpPortal subscription accepted: %s", name)
                                if all(item in acknowledged for item in subscriptions) and not connected_recorded:
                                    self._queue_connection_event("connected")
                                    self._backoff_seconds = 2.0
                                    self._dns_backoff_seconds = 2.0
                                    connected_recorded = True
                                    if self._disconnected_at is not None:
                                        gap_seconds = max(
                                            0.0,
                                            time.monotonic()
                                            - self._disconnected_at,
                                        )
                                        LOGGER.warning(
                                            "PumpPortal subscriptions recovered "
                                            "after %.1fs; migrations during the "
                                            "disconnect were not backfilled.",
                                            gap_seconds,
                                        )
                                        self._disconnected_at = None
                                    print("PumpPortal subscriptions accepted.", flush=True)
                                continue
                            if category == "migration":
                                try:
                                    self._queue_received_event(message)
                                except (OSError, RuntimeError):
                                    LOGGER.exception(
                                        "PumpPortal migration could not be durably "
                                        "spooled; reconnecting to retry intake."
                                    )
                                    raise
                                event = parse_migration_event(message)
                                if event is None:
                                    LOGGER.warning(
                                        "PumpPortal migration-shaped message was "
                                        "durably spooled but failed validation."
                                    )
                                else:
                                    LOGGER.info(
                                        "PumpPortal migration durably spooled "
                                        "mint=%s signature=%s pool=%s",
                                        event["mint"], event["signature"],
                                        event["pool"],
                                    )
                            elif category == "token_creation":
                                try:
                                    self._queue_received_token_creation(
                                        connection, message
                                    )
                                except (OSError, RuntimeError):
                                    LOGGER.exception(
                                        "PumpPortal token creation could not be "
                                        "durably spooled; reconnecting to retry intake."
                                    )
                                    raise
                            elif category == "other":
                                LOGGER.debug("Ignoring unclassified PumpPortal message: %r", message)
                except Exception as error:
                    if self.stop_event.is_set():
                        break
                    if self._disconnected_at is None:
                        self._disconnected_at = time.monotonic()
                    self._queue_connection_event("disconnected", error)
                    if isinstance(error, socket.gaierror):
                        delay = min(self._dns_backoff_seconds, 4.0)
                        retry_after = _jittered_backoff(delay, 4.0)
                        self._dns_backoff_seconds = min(delay * 2, 4.0)
                    else:
                        delay = min(
                            self._backoff_seconds,
                            MAX_RECONNECT_BACKOFF_SECONDS,
                        )
                        retry_after = _jittered_backoff(
                            delay, MAX_RECONNECT_BACKOFF_SECONDS
                        )
                        self._backoff_seconds = min(
                            delay * 2, MAX_RECONNECT_BACKOFF_SECONDS
                        )
                    message = (
                        f"PumpPortal event stream disconnected "
                        f"({type(error).__name__}): {self._redact(error)}; "
                        f"retrying in {retry_after:.1f}s. "
                        "Events during this gap are not backfilled."
                    )
                    LOGGER.error(message)
                    self._log_error(message)
                    self.stop_event.wait(retry_after)
        except Exception as error:
            self._log_error(
                f"PumpPortal stream worker stopped "
                f"({type(error).__name__}): {self._redact(error)}"
            )
        finally:
            if connection is not None:
                connection.close()
            self._persistence_stop.set()
            self._persistence_wakeup.set()
            if self.persistence_thread.ident is not None:
                self.persistence_thread.join(timeout=10)
            if self.persistence_thread.is_alive():
                LOGGER.error(
                    "PumpPortal persistence worker did not stop; "
                    "uncommitted migrations remain in the durable spool."
                )

    def _redact(self, error):
        message = str(error)
        if self.api_key:
            for secret in {
                self.api_key,
                quote(self.api_key, safe=""),
                urlencode({"api-key": self.api_key}).split("=", 1)[1],
            }:
                message = message.replace(secret, "[REDACTED]")
        return message[:1000]

    def _log_error(self, message):
        try:
            ERROR_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
            with ERROR_LOG_PATH.open("a", encoding="utf-8") as log_file:
                log_file.write(f"{utc_now()} {message}\n")
        except OSError:
            LOGGER.exception("Could not write PumpPortal error log.")
