import json
import hashlib
import logging
import os
import random
import re
import sqlite3
import threading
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
from app.token_creation import is_solana_public_key


ROOT = Path(__file__).resolve().parents[1]
ERROR_LOG_PATH = ROOT / "logs" / "pumpportal_errors.log"
WEBSOCKET_BASE_URL = "wss://pumpportal.fun/api/data"
MAX_EVENT_BYTES = 2 * 1024 * 1024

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


def parse_migration_event(message):
    if not isinstance(message, dict) or message.get("txType") != "migrate":
        return None
    mint = message.get("mint")
    signature = message.get("signature")
    pool = message.get("pool")
    if (
        not is_solana_public_key(mint)
        or not isinstance(signature, str)
        or not signature.strip()
        or not is_valid_migration_pool(pool)
    ):
        return None
    return {
        "mint": mint,
        "signature": signature.strip(),
        "pool": pool.strip(),
        "event": message,
    }


def parse_token_creation_event(message):
    if not isinstance(message, dict) or message.get("txType") != "create":
        return None
    mint = message.get("mint")
    if not is_solana_public_key(mint):
        return None
    return {"mint": mint, "event": message}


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
    message_type = str(message.get("type", message.get("status", ""))).lower()
    if message_type in {"error", "subscription_error", "failed"}:
        return "error"
    if is_pumpswap_balance_warning(message):
        return "warning"
    if "error" in message or "errors" in message:
        return "error"
    tx_type = message.get("txType")
    if tx_type == "create":
        return "token_creation"
    if tx_type == "migrate":
        return "migration"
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
    def __init__(self, db_path=DB_PATH, stop_event=None, api_key=None):
        load_dotenv(ROOT / ".env", override=False)
        self.db_path = Path(db_path)
        self.stop_event = stop_event or threading.Event()
        self.api_key = (
            api_key if api_key is not None
            else os.getenv("PUMPPORTAL_API_KEY", "")
        ).strip()
        self.thread = None
        self._backoff_seconds = 2.0
        self._start_lock = threading.Lock()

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

    def start(self):
        if not self.enabled:
            print(
                "PumpPortal migration stream disabled; set "
                "PUMPPORTAL_API_KEY to enable it. Migration and authority "
                "gates remain fail-closed.",
                flush=True,
            )
            return
        with self._start_lock:
            if self.thread is not None and self.thread.is_alive():
                return
            self.thread = threading.Thread(
                target=self._run,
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
            snapshot_row = connection.execute(
                "SELECT ts,found FROM snapshots WHERE id=? AND mint=?",
                (snapshot_id, mint),
            ).fetchone()
            if snapshot_row is None or snapshot_row[1] != 1:
                continue
            event = connection.execute(
                """SELECT event_id,signature,mint,pool,received_at,event_json
                FROM pumpportal_migration_event_inbox
                WHERE mint=? AND (pool=? OR pool IN (
                    'pump-amm','pump_amm','pumpswap','pump','raydium','meteora','raydium-cpmm','raydium-clmm','orca','lifinity'
                )) AND processing_status IN
                    ('pending','associated') AND received_at<=?
                ORDER BY received_at DESC,signature DESC LIMIT 1""",
                (mint, snapshot[2], snapshot_row[0]),
            ).fetchone()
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
    def _associate_event(connection, snapshot, event):
        try:
            raw_event = json.loads(event[5])
        except (TypeError, ValueError):
            return False
        parsed = parse_migration_event(raw_event)
        pool_matches = (
            parsed["pool"] == snapshot[2]
            if parsed and is_solana_public_key(parsed["pool"])
            else (parsed is not None and is_valid_migration_pool(parsed["pool"]))
        )
        if (
            parsed is None
            or parsed["mint"] != snapshot[1]
            or not pool_matches
            or parsed["signature"] != event[1]
        ):
            return False
        received_at = _parse_utc(event[4])
        snapshot_row = connection.execute(
            "SELECT ts,found FROM snapshots WHERE id=? AND mint=?",
            (snapshot[0], snapshot[1]),
        ).fetchone()
        snapshot_time = _parse_utc(snapshot_row[0]) if snapshot_row else None
        if (
            snapshot_row is None
            or snapshot_row[1] != 1
            or received_at is None
            or snapshot_time is None
            or snapshot_time < received_at
        ):
            return False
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
        connection.execute(
            """INSERT INTO callout_snapshot_rechecks
            (snapshot_id,mint,reason,created_at,attempts,next_attempt_at,last_error)
            VALUES (?,?,?, ?,0,NULL,NULL)
            ON CONFLICT(snapshot_id) DO UPDATE SET
                mint=excluded.mint,reason=excluded.reason,
                created_at=excluded.created_at,next_attempt_at=NULL,
                last_error=NULL""",
            (snapshot[0], snapshot[1], "pumpportal_migration_evidence", utc_now()),
        )
        return True

    def _persist_event(self, connection, message):
        if not isinstance(message, dict) or message.get("txType") != "migrate":
            return False
        event = parse_migration_event(message)
        received_at = utc_now()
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
            return bool(cursor.rowcount)

        inserted, _ = run_write_transaction(
            connection, "persist_migration_event", persist,
            component="pumpportal", base_delay=0.05,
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
                "PumpPortal reused a migration event identifier for "
                "different event data."
            )
        return False

    def _persist_token_creation(self, connection, message):
        event = parse_token_creation_event(message)
        event_json = json.dumps(
            message, ensure_ascii=True, separators=(",", ":"), sort_keys=True
        )
        received_at = utc_now()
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
            symbol = message.get("symbol")
            connection.execute(
                """INSERT INTO candidates (mint,first_seen_at,symbol)
                VALUES (?,?,?)
                ON CONFLICT(mint) DO UPDATE SET
                    symbol=COALESCE(candidates.symbol,excluded.symbol)""",
                (
                    mint,
                    received_at,
                    symbol if isinstance(symbol, str) else None,
                ),
            )
            return bool(inserted)

        saved, _ = run_write_transaction(
            connection, "persist_token_creation", persist,
            component="pumpportal", base_delay=0.05,
        )
        return saved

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
        if "new token" in text or "newtoken" in text or "create" in text:
            return "subscribeNewToken"
        return None

    def _run(self):
        connection = None
        try:
            while not self.stop_event.is_set():
                try:
                    if connection is None:
                        connection = connect_database(self.db_path)
                    uri = pumpportal_websocket_url(self.api_key)
                    with websocket_connect(
                        uri,
                        open_timeout=10,
                        close_timeout=5,
                        ping_interval=20,
                        ping_timeout=20,
                        max_size=MAX_EVENT_BYTES,
                    ) as websocket:
                        subscriptions = ("subscribeMigration", "subscribeNewToken")
                        for method in subscriptions:
                            websocket.send(json.dumps({"method": method}))
                        acknowledged = set()
                        connected_recorded = False
                        while not self.stop_event.is_set():
                            try:
                                raw_message = websocket.recv(timeout=1)
                            except TimeoutError:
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
                                LOGGER.warning("PumpPortal nonfatal warning: %s", warning)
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
                                    name = next(
                                        (item for item in subscriptions if item not in acknowledged),
                                        None,
                                    )
                                if name is not None:
                                    acknowledged.add(name)
                                    LOGGER.info("PumpPortal subscription accepted: %s", name)
                                if acknowledged == set(subscriptions) and not connected_recorded:
                                    self._record_connection_event(connection, "connected")
                                    self._backoff_seconds = 2.0
                                    connected_recorded = True
                                    print(
                                        "PumpPortal migration and new-token subscriptions accepted.",
                                        flush=True,
                                    )
                                continue
                            if category == "migration":
                                self._persist_event(connection, message)
                            elif category == "token_creation":
                                if not self._persist_token_creation(connection, message):
                                    LOGGER.debug("PumpPortal token event was already stored.")
                            elif category == "other":
                                LOGGER.debug("Ignoring unclassified PumpPortal message: %r", message)
                except Exception as error:
                    if self.stop_event.is_set():
                        break
                    if connection is not None and connection.in_transaction:
                        try:
                            connection.rollback()
                        except sqlite3.Error:
                            connection.close()
                            connection = None
                    if connection is not None:
                        self._record_connection_event(
                            connection, "disconnected", error
                        )
                    delay = min(self._backoff_seconds, 60.0)
                    retry_after = delay + random.uniform(0, delay * 0.25)
                    self._log_error(
                        f"PumpPortal migration stream disconnected "
                        f"({type(error).__name__}): {self._redact(error)}; "
                        f"retrying in {retry_after:.1f}s"
                    )
                    self.stop_event.wait(retry_after)
                    self._backoff_seconds = min(delay * 2, 60.0)
        except Exception as error:
            self._log_error(
                f"PumpPortal migration worker stopped "
                f"({type(error).__name__}): {self._redact(error)}"
            )
        finally:
            if connection is not None:
                connection.close()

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
