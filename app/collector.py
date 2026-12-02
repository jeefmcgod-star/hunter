import json
import logging
import math
import os
import re
import signal
import sqlite3
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event

import httpx

from app.db import (
    DB_PATH,
    SQLITE_RUNTIME_BUSY_TIMEOUT_MS,
    SQLITE_SLOW_WRITE_SECONDS,
    connect,
    run_write_transaction,
)
from app.pumpportal import (
    PumpPortalMigrationWorker,
    parse_migration_event,
)
from app.kol_wallet_tracker import KolWalletTrackerWorker
from app.migration_enrichment import (
    record_stage_request,
    record_stage_result,
    stage_retry_at,
)
from app.mint_authority import MintAuthorityWorker
from app.metrics import derive_market_metrics
from app.pairing import build_pairing_context
from app.token_creation import is_solana_public_key
from app.providers.solana_tracker import configured_solana_tracker_api_keys
from app.solana_tracker_collection import SolanaTrackerCollectionWorker
from app.solana_tracker_rpc_migrations import SolanaTrackerRpcMigrationWorker
from app.sources import (
    DEX_BATCH_URL,
    dexscreener_lookup,
    dexscreener_migration_lookup,
)


ERROR_LOG_PATH = Path(__file__).resolve().parents[1] / "logs" / "collector_errors.log"
ROOT = Path(__file__).resolve().parents[1]
LOGGER = logging.getLogger(__name__)
_COLLECTOR_STOP_EVENT = None
CALL_OUTCOME_OBSERVATION_INTERVAL_SECONDS = 600
CALL_OUTCOME_OBSERVATION_RETRY_BASE_SECONDS = 30
CALL_OUTCOME_OBSERVATION_RETRY_MAX_SECONDS = 300
CALL_OUTCOME_MAX_OBSERVATION_GAP_MINUTES = 15
ORDINARY_MINT_RESERVE_PER_PASS = 300
MIGRATION_FIRST_BATCH_SIZE = 30
DEX_FAILURE_RETRY_BASE_SECONDS = 60
DEX_FAILURE_RETRY_MAX_SECONDS = 1800
DEX_FAILURE_STATUSES = frozenset({"request_failure", "invalid_response"})
COLLECTOR_POLL_INTERVAL_SECONDS = 15


def _safe_print(*args, **kwargs):
    try:
        print(*args, **kwargs)
    except OSError:
        if _COLLECTOR_STOP_EVENT is not None:
            _COLLECTOR_STOP_EVENT.set()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def _migration_protocol_dex_id(pool):
    if not isinstance(pool, str):
        return None
    value = pool.strip().casefold().replace("_", "-")
    if value in {"pump", "pump-amm", "pumpswap"}:
        return "pumpswap"
    if value.startswith("raydium"):
        return "raydium"
    if value == "meteora":
        return "meteora"
    if value == "orca":
        return "orca"
    if value == "lifinity":
        return "lifinity"
    return None


def _pair_matches_migration_destination(mint, pair, pool):
    pairing = build_pairing_context(mint, pair)
    if (
        pairing is None
        or pairing.get("pairing_status") != "verified_exact_mint"
        or pairing.get("target_token_mint") != mint
    ):
        return False
    if is_solana_public_key(pool):
        return pair.get("pairAddress") == pool
    expected_dex = _migration_protocol_dex_id(pool)
    return bool(
        expected_dex
        and str(pair.get("dexId") or "").strip().casefold() == expected_dex
    )


def log_cycle_exception(context=None):
    header = utc_now()
    if context:
        header = f"{header} {context}"
    message = f"{header}\r\n{traceback.format_exc()}\r\n"
    try:
        ERROR_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        with ERROR_LOG_PATH.open("a", encoding="utf-8") as error_log:
            error_log.write(message)
    except OSError as log_error:
        try:
            sys.stderr.write(
                f"Could not write collector error log: {log_error}\r\n{message}"
            )
        except OSError:
            pass


def parse_mcap(pair):
    return numeric_value(pair.get("marketCap"))


def parse_price_usd(pair):
    value = pair.get("priceUsd")
    if isinstance(value, str):
        try:
            value = float(value.strip())
        except ValueError:
            return None
    return numeric_value(value)


def numeric_value(value):
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
    ):
        return None
    return value


def _safe_error_details(value):
    if value is None or value == "":
        return None
    text = str(value or "").replace("\r", " ").replace("\r\n", " ")
    for pattern in (
        r"(?i)(authorization\s*[:=]\s*(?:bearer\s+)?)[^\s,;]+",
        r"(?i)(x-api-key\s*[:=]\s*)[^\s,;]+",
        r"(?i)(api[_-]?key\s*[=:]\s*)[^\s,;]+",
        r"(?i)(bearer\s+)[A-Za-z0-9._~+/-]+",
    ):
        text = re.sub(pattern, r"\1[REDACTED]", text)
    return text[:4000]


def _pairs_by_candidate(pairs, candidate_mints):
    """Group only valid Solana pairs that contain each exact requested mint."""
    wanted = set(candidate_mints)
    grouped = {}
    for pair in pairs if isinstance(pairs, list) else ():
        for mint in wanted:
            if build_pairing_context(mint, pair) is not None:
                grouped.setdefault(mint, []).append(pair)
    return grouped


def _enqueue_pending_migration_candidates(connection, now):
    result, _ = run_write_transaction(
        connection,
        "enqueue_pending_migration_candidates",
        lambda: _enqueue_pending_migration_candidates_impl(connection, now),
        component="collector",
    )
    return result


def _enqueue_pending_migration_candidates_impl(connection, now):
    """Recover every valid, unassociated migration mint into candidate discovery."""
    rows = connection.execute(
        """SELECT event_id,signature,mint,pool,received_at,event_json
        FROM pumpportal_migration_event_inbox
        WHERE processing_status='pending'
        ORDER BY received_at,event_id"""
    ).fetchall()
    enqueued = set()
    for row in rows:
        try:
            event = parse_migration_event(json.loads(row[5]))
        except (TypeError, ValueError, json.JSONDecodeError):
            event = None
        if (
            event is None
            or event["mint"] != row[2]
            or event["pool"] != row[3]
            or event["signature"] != row[1]
        ):
            connection.execute(
                """UPDATE pumpportal_migration_event_inbox
                SET processing_status='rejected_invalid_event',processed_at=?,
                    processing_error=?
                WHERE event_id=? AND processing_status='pending'""",
                (
                    now.isoformat(),
                    "Stored migration event failed replay validation.",
                    row[0],
                ),
            )
            continue
        connection.execute(
            """INSERT INTO candidates (mint,first_seen_at,last_pool_seen_at)
            VALUES (?,?,?) ON CONFLICT(mint) DO UPDATE SET
                first_seen_at=COALESCE(candidates.first_seen_at,excluded.first_seen_at),
                last_pool_seen_at=COALESCE(
                    candidates.last_pool_seen_at,excluded.last_pool_seen_at
                )""",
            (event["mint"], row[4], row[4]),
        )
        stop_reason = _candidate_tracking_stop_reason(
            connection, event["mint"], now
        )
        if stop_reason is not None:
            connection.execute(
                """UPDATE pumpportal_migration_event_inbox
                SET processing_status='expired_tracking_window',
                    processed_at=?,next_discovery_at=NULL,
                    processing_error=?
                WHERE event_id=? AND processing_status='pending'""",
                (now.isoformat(), stop_reason, row[0]),
            )
            continue
        connection.execute(
            """UPDATE pumpportal_migration_event_inbox
            SET next_discovery_at=COALESCE(next_discovery_at,received_at),
                processing_error=CASE
                    WHEN processing_error IS NULL THEN 'waiting_for_market_snapshot'
                    ELSE processing_error END
            WHERE event_id=? AND processing_status='pending'""",
            (row[0],),
        )
        enqueued.add(event["mint"])
    return enqueued


def _mark_migration_discovery_attempt(
    connection, mint, attempted_at, outcome, error=None,
):
    run_write_transaction(
        connection,
        "mark_migration_discovery_attempt",
        lambda: _mark_migration_discovery_attempt_impl(
            connection, mint, attempted_at, outcome, error
        ),
        component="collector",
    )


def _mark_migration_discovery_attempt_impl(
    connection, mint, attempted_at, outcome, error,
):
    current = datetime.fromisoformat(attempted_at.replace("Z", "+00:00"))
    if current.tzinfo is None:
        current = current.replace(tzinfo=timezone.utc)
    rows = connection.execute(
        """SELECT event_id,discovery_attempts
        FROM pumpportal_migration_event_inbox
        WHERE mint=? AND processing_status='pending'""",
        (mint,),
    ).fetchall()
    for event_id, attempts in rows:
        attempts = (attempts or 0) + 1
        delay = _migration_retry_delay(attempts)
        reason = (
            "provider_request_failed" if outcome == "request_failure"
            else "provider_response_invalid" if outcome == "invalid_response"
            else "provider_returned_no_market_pair" if outcome == "success_empty"
            else str(error or "waiting_for_lifecycle_match")[:400]
        )
        connection.execute(
            """UPDATE pumpportal_migration_event_inbox
            SET discovery_attempts=?,next_discovery_at=?,
                last_discovery_error=?,processing_error=?
            WHERE event_id=? AND processing_status='pending'""",
            (
                attempts,
                (current + timedelta(seconds=delay)).isoformat(),
                str(error)[:400] if error else reason,
                reason,
                event_id,
            ),
        )


def _migration_retry_delay(attempts):
    """Return the bounded exponential delay for migration discovery retries."""
    return min(15 * (2 ** min(max(int(attempts) - 1, 0), 5)), 300)


def _persist_collection_status(
    connection, provider, data_type, snapshot_id, mint, status, attempted_at,
    provider_observed_at=None, pages=0, records=0, error=None, details=None,
):
    """Append source-attempt state to the existing per-snapshot status table."""
    existing = connection.execute(
        """SELECT status,provider_observed_at,records_collected,error,details_json
        FROM collection_status
        WHERE provider=? AND data_type=? AND snapshot_id=?""",
        (provider, data_type, snapshot_id),
    ).fetchone()
    details = dict(details or {})
    attempt_history = []
    last_successful = None
    if existing is not None:
        prior_details = {}
        try:
            prior_details = json.loads(existing[4]) if existing[4] else {}
        except (TypeError, ValueError, json.JSONDecodeError):
            prior_details = {}
        if isinstance(prior_details, dict):
            prior_history = prior_details.get("attempt_history", [])
            if isinstance(prior_history, list):
                attempt_history = list(prior_history)
            last_successful = prior_details.get("last_successful_observation")
        if not attempt_history:
            attempt_history.append({
                "status": existing[0],
                "observed_at": existing[1],
                "records": existing[2],
                "error": existing[3],
            })
        if (last_successful is None and existing[1] is not None
                and isinstance(existing[2], int) and existing[2] > 0):
            last_successful = {
                "status": existing[0],
                "observed_at": existing[1],
                "records": existing[2],
            }
    current_attempt = {
        "status": status,
        "observed_at": attempted_at,
        "records": records,
        "error": _safe_error_details(error),
    }
    attempt_history.append(current_attempt)
    if records > 0 and provider_observed_at is not None:
        last_successful = {
            "status": status,
            "observed_at": provider_observed_at,
            "records": records,
        }
    details["attempt_history"] = attempt_history
    if last_successful is not None:
        details["last_successful_observation"] = last_successful
    connection.execute(
        """INSERT INTO collection_status
        (provider,data_type,snapshot_id,mint,status,provider_observed_at,
         pages_collected,records_collected,error,details_json,updated_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT(provider,data_type,snapshot_id) DO UPDATE SET
            status=excluded.status,
            provider_observed_at=excluded.provider_observed_at,
            pages_collected=excluded.pages_collected,
            records_collected=excluded.records_collected,
            error=excluded.error,
            details_json=excluded.details_json,
            updated_at=excluded.updated_at""",
        (
            provider, data_type, snapshot_id, mint, status,
            provider_observed_at, pages, records,
            _safe_error_details(error),
            json.dumps(details, ensure_ascii=False, separators=(",", ":")),
            attempted_at,
        ),
    )


def _persist_dexscreener_batch_observation(
    connection, mints, fetched_at, status, outcome, *,
    decoded_payload=None, payload_available=False, error=None,
):
    """Append one complete decoded DexScreener batch response or attempt."""
    response_json = (
        json.dumps(decoded_payload, ensure_ascii=False, separators=(",", ":"))
        if payload_available else None
    )
    http_status = (
        status if isinstance(status, int) and not isinstance(status, bool)
        else None
    )

    def persist():
        cursor = connection.execute(
            """INSERT INTO dexscreener_batch_observations
            (endpoint,requested_mints_json,fetched_at,http_status,outcome,
             response_json,error)
            VALUES (?,?,?,?,?,?,?)""",
            (
                DEX_BATCH_URL.split("{}")[0],
                json.dumps(mints, ensure_ascii=False, separators=(",", ":")),
                fetched_at,
                http_status,
                outcome,
                response_json,
                _safe_error_details(error),
            ),
        )
        return cursor.lastrowid

    observation_id, _ = run_write_transaction(
        connection, "persist_dexscreener_batch_observation", persist,
        component="collector",
    )
    return observation_id


def _last_successful_market_observation(connection, mint):
    row = connection.execute(
        """SELECT id,market_source,market_source_ts FROM snapshots
        WHERE mint=? AND found=1 AND market_source_ts IS NOT NULL
        ORDER BY datetime(market_source_ts) DESC,id DESC LIMIT 1""",
        (mint,),
    ).fetchone()
    if row is None:
        return None
    return {
        "snapshot_id": row[0],
        "provider": row[1],
        "observed_at": row[2],
    }


def _dex_pair_response_malformed(pairs):
    """Count structurally unusable entries without rejecting valid siblings."""
    malformed = 0
    for pair in pairs if isinstance(pairs, list) else ():
        if not isinstance(pair, dict) or pair.get("chainId") != "solana":
            malformed += 1
            continue
        if not isinstance(pair.get("pairAddress"), str) or not pair["pairAddress"]:
            malformed += 1
            continue
        if any(
            not isinstance(pair.get(side), dict)
            or not isinstance(pair[side].get("address"), str)
            or not pair[side]["address"]
            for side in ("baseToken", "quoteToken")
        ):
            malformed += 1
    return malformed


def integer_value(value):
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    return None


def _valid_utc_timestamp(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        return None
    return parsed.astimezone(timezone.utc)


def _observation_gap_report(
    decision_ts, observation_timestamps, horizon_minutes, max_gap_minutes,
    checked_at=None,
):
    decision = _valid_utc_timestamp(decision_ts)
    if decision is None:
        return {"status": "invalid_decision_timestamp", "gaps_minutes": []}
    horizon_end = decision + timedelta(minutes=horizon_minutes)
    observations = sorted(
        parsed
        for value in observation_timestamps
        if (parsed := _valid_utc_timestamp(value)) is not None
        and decision < parsed <= horizon_end
    )
    points = [decision, *observations]
    gaps = [
        (later - earlier).total_seconds() / 60
        for earlier, later in zip(points, points[1:])
    ]
    largest_gap = max(gaps, default=None)
    now = checked_at or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    monitoring_gap = (
        (now.astimezone(timezone.utc) - points[-1]).total_seconds() / 60
        if now < horizon_end else None
    )
    terminal_gap = (
        (horizon_end - points[-1]).total_seconds() / 60
        if now >= horizon_end else None
    )
    exceeded = any(gap > max_gap_minutes for gap in gaps) or (
        monitoring_gap is not None and monitoring_gap > max_gap_minutes
    ) or (terminal_gap is not None and terminal_gap > max_gap_minutes)
    return {
        "status": "gap_exceeded" if exceeded else "on_track",
        "first_observation_gap_minutes": gaps[0] if gaps else None,
        "inter_observation_gaps_minutes": gaps[1:],
        "largest_observed_gap_minutes": largest_gap,
        "current_gap_minutes": monitoring_gap,
        "gap_to_horizon_end_minutes": terminal_gap,
        "observation_count": len(observations),
        "horizon_end_ts": horizon_end.isoformat(),
    }


def _observation_is_usable(row):
    return (
        row["found"] == 1
        and _valid_utc_timestamp(row["market_source_ts"]) is not None
        and isinstance(row["price_usd"], (int, float))
        and not isinstance(row["price_usd"], bool)
        and math.isfinite(row["price_usd"])
        and row["price_usd"] > 0
        and any(
            isinstance(row[key], (int, float))
            and not isinstance(row[key], bool)
            and math.isfinite(row[key])
            and row[key] > 0
            for key in ("market_cap_usd",)
        )
    )


def _load_watch_settings():
    return {
        "observation_interval_seconds": CALL_OUTCOME_OBSERVATION_INTERVAL_SECONDS,
        "observation_retry_base_seconds": CALL_OUTCOME_OBSERVATION_RETRY_BASE_SECONDS,
        "observation_retry_max_seconds": CALL_OUTCOME_OBSERVATION_RETRY_MAX_SECONDS,
        "max_observation_gap_minutes": CALL_OUTCOME_MAX_OBSERVATION_GAP_MINUTES,
        "ordinary_mint_reserve_per_pass": ORDINARY_MINT_RESERVE_PER_PASS,
    }


def _callout_timing_settings():
    path = ROOT / "config" / "collection.json"
    with path.open(encoding="utf-8") as source:
        settings = json.load(source).get("callout_timing", {})
    if not isinstance(settings, dict):
        raise ValueError("collection.json callout_timing must be an object")
    return settings


def _candidate_needs_fast_observation(connection, mint, settings):
    row = connection.execute(
        """SELECT price_change_m5_pct,ts
        FROM snapshots WHERE mint=? AND found=1
        ORDER BY ts DESC,id DESC LIMIT 1""",
        (mint,),
    ).fetchone()
    if row is None:
        return False
    volatile_move = settings.get("volatile_m5_price_change_pct", 10.0)
    try:
        volatile = (
            isinstance(row["price_change_m5_pct"], (int, float))
            and not isinstance(row["price_change_m5_pct"], bool)
            and abs(row["price_change_m5_pct"]) >= float(volatile_move)
        )
    except (TypeError, ValueError):
        return False
    return volatile


def _candidate_tracking_stop_reason(connection, mint, now):
    """Stop routine candidate tracking at one hour or the $100k cap ceiling."""
    cap_row = connection.execute(
        """SELECT 1 FROM snapshots
        WHERE mint=? AND found=1 AND market_cap_usd>=100000
        LIMIT 1""",
        (mint,),
    ).fetchone()
    if cap_row is not None:
        return "market_cap_reached_100k"

    row = connection.execute(
        "SELECT first_seen_at FROM candidates WHERE mint=?",
        (mint,),
    ).fetchone()
    created_at = (
        _valid_utc_timestamp(row[0]) if row is not None else None
    )
    if created_at is not None and now >= created_at + timedelta(hours=1):
        return "observed_age_reached_1h"
    return None


def _dexscreener_failure_retry_delay(connection, mint):
    """Return bounded backoff for consecutive failed market-data attempts."""
    rows = connection.execute(
        """SELECT status FROM collection_status
        WHERE provider='dexscreener' AND data_type='market_data' AND mint=?
        ORDER BY id DESC LIMIT 6""",
        (mint,),
    ).fetchall()
    failures = 0
    for row in rows:
        if row["status"] not in DEX_FAILURE_STATUSES:
            break
        failures += 1
    if not failures:
        return None
    delay = DEX_FAILURE_RETRY_BASE_SECONDS * (2 ** min(failures - 1, 5))
    return min(delay, DEX_FAILURE_RETRY_MAX_SECONDS)


def _maybe_dormant_low_cap_candidate(connection, mint, now, settings):
    dormancy = settings.get("below_market_cap_dormancy", {})
    if not isinstance(dormancy, dict) or not dormancy.get("enabled", True):
        return False
    threshold = float(dormancy.get("market_cap_usd", 0))
    max_age = max(
        0,
        int(dormancy.get(
            "freshness_seconds",
            settings.get("max_market_data_age_seconds", 180),
        )),
    )
    row = connection.execute(
        """SELECT s.id,s.ts,s.market_source_ts,s.market_data_status,
                  s.market_cap_usd,s.pair_address,s.pairing_status,
                  s.target_token_mint,c.last_pool_seen_at
        FROM candidates c
        JOIN snapshots s ON s.mint=c.mint AND s.found=1
        WHERE c.mint=?
        ORDER BY datetime(s.ts) DESC,s.id DESC LIMIT 1""",
        (mint,),
    ).fetchone()
    if row is None:
        return False
    snapshot_ts = _valid_utc_timestamp(row["ts"])
    source_ts = _valid_utc_timestamp(row["market_source_ts"])
    last_pool_seen = _valid_utc_timestamp(row["last_pool_seen_at"])
    market_cap = row["market_cap_usd"]
    if (
        snapshot_ts is None
        or source_ts is None
        or source_ts > now
        or snapshot_ts > now
        or (now - source_ts).total_seconds() > max_age
        or (last_pool_seen is not None and last_pool_seen > snapshot_ts)
        or row["market_data_status"] != "complete"
        or row["pairing_status"] != "verified_exact_mint"
        or row["target_token_mint"] != mint
        or not isinstance(row["pair_address"], str)
        or not row["pair_address"]
        or not isinstance(market_cap, (int, float))
        or isinstance(market_cap, bool)
        or not math.isfinite(market_cap)
        or market_cap >= threshold
    ):
        return False
    if connection.execute(
        """SELECT 1 FROM token_lifecycle_observations
        WHERE mint=? AND source='pumpportal'
          AND status='MIGRATED_CONFIRMED' LIMIT 1""",
        (mint,),
    ).fetchone() is not None:
        return False
    if connection.execute(
        """SELECT 1 FROM pumpportal_migration_event_inbox
        WHERE mint=? AND processing_status='pending' LIMIT 1""",
        (mint,),
    ).fetchone() is not None:
        return False
    exclusion_details = json.dumps(
        {
            "reason": "fresh_complete_exact_pair_below_market_cap",
            "market_cap_usd": market_cap,
            "threshold_usd": threshold,
            "market_source_ts": row["market_source_ts"],
        },
        separators=(",", ":"),
    )
    result, _ = run_write_transaction(
        connection,
        "mark_dormant_low_cap_candidate",
        lambda: connection.execute(
            """INSERT OR IGNORE INTO candidate_tracking_exclusions
            (mint,excluded_at,snapshot_id,failed_criteria_json,exclusion_type)
            VALUES (?,?,?,?, 'below_market_cap')""",
            (mint, now.isoformat(), row["id"], exclusion_details),
        ).rowcount > 0,
        component="collector",
    )
    return result


def _prune_unreferenced_snapshots(connection, now, settings):
    retention = settings.get("snapshot_retention", {})
    if not isinstance(retention, dict) or not retention.get("enabled", True):
        return 0
    retain_days = max(1, int(retention.get("retain_days", 30)))
    batch_size = min(500, max(1, int(retention.get("batch_size", 100))))
    cutoff = (now - timedelta(days=retain_days)).isoformat()
    table_rows = connection.execute(
        """SELECT name FROM sqlite_master
        WHERE type='table' AND name NOT LIKE 'sqlite_%'"""
    ).fetchall()
    references = []
    for table_row in table_rows:
        table = table_row["name"] if isinstance(table_row, sqlite3.Row) else table_row[0]
        columns = connection.execute(
            f"PRAGMA table_info({table!r})"
        ).fetchall()
        for column_row in columns:
            column = column_row["name"] if isinstance(
                column_row, sqlite3.Row
            ) else column_row[1]
            if column in {
                "snapshot_id",
                "matched_snapshot_id",
                "performance_cursor_snapshot_id",
                "last_snapshot_id",
            }:
                references.append((table, column))
    unreferenced = []
    for table, column in references:
        escaped_table = table.replace('"', '""')
        escaped_column = column.replace('"', '""')
        unreferenced.append(
            f'NOT EXISTS (SELECT 1 FROM "{escaped_table}" '
            f'WHERE "{escaped_table}"."{escaped_column}"=s.id)'
        )
    reference_guard = " AND ".join(unreferenced) or "1"
    rows = connection.execute(
        f"""SELECT s.id FROM snapshots s
        WHERE datetime(s.ts)<datetime(?)
          AND s.id < (
              SELECT MAX(newer.id) FROM snapshots newer
              WHERE newer.mint=s.mint
          )
          AND {reference_guard}
        ORDER BY datetime(s.ts),s.id LIMIT ?""",
        (cutoff, batch_size),
    ).fetchall()
    snapshot_ids = [
        row["id"] if isinstance(row, sqlite3.Row) else row[0]
        for row in rows
    ]
    if not snapshot_ids:
        return 0

    placeholders = ",".join("?" for _ in snapshot_ids)

    def delete_still_unreferenced():
        rows = connection.execute(
            f"""SELECT s.id FROM snapshots s
            WHERE s.id IN ({placeholders})
              AND datetime(s.ts)<datetime(?)
              AND s.id < (
                  SELECT MAX(newer.id) FROM snapshots newer
                  WHERE newer.mint=s.mint
              )
              AND {reference_guard}""",
            (*snapshot_ids, cutoff),
        ).fetchall()
        ids_to_delete = [
            row["id"] if isinstance(row, sqlite3.Row) else row[0]
            for row in rows
        ]
        if not ids_to_delete:
            return 0
        delete_placeholders = ",".join("?" for _ in ids_to_delete)
        connection.execute(
            f"DELETE FROM snapshots WHERE id IN ({delete_placeholders})",
            ids_to_delete,
        )
        return len(ids_to_delete)

    deleted, _ = run_write_transaction(
        connection,
        "prune_unreferenced_snapshots",
        delete_still_unreferenced,
        component="collector",
    )
    return deleted


def _candidate_pump_priority(connection, mint, settings):
    """Return positive recent price momentum for scheduling priority only."""
    row = connection.execute(
        """SELECT ts,market_source_ts,price_return_m5_pct
        FROM snapshots WHERE mint=? AND found=1
        ORDER BY ts DESC,id DESC LIMIT 1""",
        (mint,),
    ).fetchone()
    if row is None:
        return None
    snapshot_time = _valid_utc_timestamp(row["ts"])
    source_time = _valid_utc_timestamp(row["market_source_ts"])
    if snapshot_time is None or source_time is None or source_time > snapshot_time:
        return None
    max_age = max(
        0,
        int(settings.get("max_market_data_age_seconds", 180)),
    )
    if (datetime.now(timezone.utc) - source_time).total_seconds() > max_age:
        return None
    change = row["price_return_m5_pct"]
    threshold = settings.get("volatile_m5_price_change_pct", 10.0)
    if (
        not isinstance(change, (int, float)) or isinstance(change, bool)
        or not math.isfinite(change)
        or change < float(threshold)
    ):
        return None
    return float(change)


def _mark_watch_success(connection, mint, observation_ts):
    return run_write_transaction(
        connection,
        "mark_callout_watch_success",
        lambda: _mark_watch_success_impl(connection, mint, observation_ts),
        component="collector",
    )


def _mark_watch_success_impl(connection, mint, observation_ts):
    connection.execute(
        """UPDATE callout_observation_watch_state
        SET last_successful_observation_ts=?,next_attempt_at=NULL,
            consecutive_failures=0,last_error=NULL,updated_at=?
        WHERE mint=?""",
        (observation_ts, observation_ts, mint),
    )


def _callout_observation_watch_mints(connection, now):
    """Post-callout outcome sampling is disabled; never schedule callout watches."""
    return {}


def _ensure_watch_state(connection, mint, decision_ts, now):
    """Create watch state without overwriting an existing sampling history."""
    run_write_transaction(
        connection,
        "ensure_callout_watch_state",
        lambda: _ensure_watch_state_impl(
            connection, mint, decision_ts, now
        ),
        component="collector",
    )


def _ensure_callout_watch_states(connection, watched_mints, now):
    if not watched_mints:
        return

    def persist():
        for mint, records in watched_mints.items():
            _ensure_watch_state_impl(
                connection,
                mint,
                min(records, key=lambda record: record["decision_ts"])[
                    "decision_ts"
                ],
                now,
            )

    run_write_transaction(
        connection,
        "ensure_callout_watch_states",
        persist,
        component="collector",
    )


def _ensure_watch_state_impl(connection, mint, decision_ts, now):
    now_ts = now.isoformat()
    connection.execute(
        """INSERT OR IGNORE INTO callout_observation_watch_state
        (mint,decision_ts,last_requested_at,updated_at)
        VALUES (?,?,?,?)""",
        (mint, decision_ts, "", now_ts),
    )
    existing = connection.execute(
        "SELECT decision_ts FROM callout_observation_watch_state WHERE mint=?",
        (mint,),
    ).fetchone()
    existing_ts = (
        _valid_utc_timestamp(existing["decision_ts"])
        if existing is not None else None
    )
    requested_ts = _valid_utc_timestamp(decision_ts)
    if requested_ts is not None and (
        existing_ts is None or requested_ts < existing_ts
    ):
        connection.execute(
            """UPDATE callout_observation_watch_state
            SET decision_ts=?,updated_at=? WHERE mint=?""",
            (decision_ts, now_ts, mint),
        )


def _mark_watch_request(connection, mints, requested_at):
    """Persist request time and clear an obsolete retry schedule."""
    run_write_transaction(
        connection,
        "mark_callout_watch_request",
        lambda: _mark_watch_request_impl(connection, mints, requested_at),
        component="collector",
    )


def _mark_watch_request_impl(connection, mints, requested_at):
    requested_ts = requested_at.isoformat()
    connection.executemany(
        """UPDATE callout_observation_watch_state
        SET last_requested_at=?,next_attempt_at=NULL,updated_at=?
        WHERE mint=?""",
        ((requested_ts, requested_ts, mint) for mint in mints),
    )


def _mark_watch_failure(
    connection, mints, failed_at, error, settings, *, commit=True,
):
    """Schedule bounded exponential retries without changing success time."""
    base_delay = settings.get(
        "observation_retry_base_seconds",
        CALL_OUTCOME_OBSERVATION_RETRY_BASE_SECONDS,
    )
    max_delay = settings.get(
        "observation_retry_max_seconds",
        CALL_OUTCOME_OBSERVATION_RETRY_MAX_SECONDS,
    )
    if (
        isinstance(base_delay, bool)
        or not isinstance(base_delay, int)
        or base_delay < 1
        or isinstance(max_delay, bool)
        or not isinstance(max_delay, int)
        or max_delay < 1
    ):
        raise ValueError("watch retry delays must be positive integers")
    def persist():
        failed_ts = failed_at.isoformat()
        for mint in mints:
            row = connection.execute(
                """SELECT consecutive_failures
                FROM callout_observation_watch_state WHERE mint=?""",
                (mint,),
            ).fetchone()
            failures = (row["consecutive_failures"] if row is not None else 0) + 1
            delay = min(max_delay, base_delay * (2 ** min(failures - 1, 30)))
            retry_ts = (failed_at + timedelta(seconds=delay)).isoformat()
            connection.execute(
                """UPDATE callout_observation_watch_state
                SET next_attempt_at=?,consecutive_failures=?,last_error=?,
                    updated_at=? WHERE mint=?""",
                (retry_ts, failures, str(error)[:500], failed_ts, mint),
            )

    if commit:
        run_write_transaction(
            connection,
            "mark_callout_watch_failure",
            persist,
            component="collector",
        )
    else:
        persist()


def _persist_mint_snapshot(
    connection, mint, cycle_ts, pairs, feature_settings, watched,
    watch_settings, source_observation=None,
):
    profile = {}
    started = time.monotonic()
    try:
        return _persist_mint_snapshot_impl(
            connection, mint, cycle_ts, pairs, feature_settings, watched,
            watch_settings, source_observation, profile,
        )
    finally:
        total_ms = (time.monotonic() - started) * 1000
        diagnostics_enabled = (
            os.getenv("HUNTER_SQLITE_WRITE_DIAGNOSTICS", "")
            .strip().lower() in {"1", "true", "yes", "on"}
        )
        if (
            total_ms >= SQLITE_SLOW_WRITE_SECONDS * 1000
            or diagnostics_enabled
        ):
            LOGGER.info(
                "collector_snapshot_profile mint=%s total_ms=%.3f "
                "snapshot_write_ms=%.3f selection_ms=%.3f "
                "history_query_ms=%.3f metric_derivation_ms=%.3f "
                "history_rows=%s snapshot_insert_ms=%.3f "
                "collection_status_ms=%.3f",
                mint, total_ms,
                profile.get("snapshot_write_ms", 0.0),
                profile.get("selection_ms", 0.0),
                profile.get("history_query_ms", 0.0),
                profile.get("metric_derivation_ms", 0.0),
                profile.get("history_rows", 0),
                profile.get("snapshot_insert_ms", 0.0),
                profile.get("collection_status_ms", 0.0),
            )


def _persist_mint_snapshot_impl(
    connection, mint, cycle_ts, pairs, feature_settings, watched,
    watch_settings, source_observation, profile,
):
    source_observation = source_observation or {}
    snapshot_started = time.monotonic()
    snapshot = write_snapshot(
        connection, mint, cycle_ts, pairs, feature_settings,
        source_outcome=source_observation.get("outcome"),
        source_attempt_ts=source_observation.get("attempted_at"),
        source_http_status=source_observation.get("http_status"),
        source_error=source_observation.get("error"),
        source_details=source_observation.get("details"),
        _profile=profile,
    )
    profile["snapshot_write_ms"] = (time.monotonic() - snapshot_started) * 1000
    if snapshot is not None and source_observation:
        snapshot_id = snapshot[0]
        source_row = connection.execute(
            "SELECT market_source_ts FROM snapshots WHERE id=?", (snapshot_id,)
        ).fetchone()
        outcome = source_observation["outcome"]
        status_details = {
            "outcome": outcome,
            "attempted_at": source_observation["attempted_at"],
            "http_status": source_observation.get("http_status"),
            "records": source_observation.get("records", 0),
            **(source_observation.get("details") or {}),
        }
        if outcome != "success_with_data":
            status_details["previous_successful_observation"] = (
                _last_successful_market_observation(connection, mint)
            )
            status_details["previous_observation_freshness"] = (
                "not_refreshed_by_this_attempt"
            )
        status_started = time.monotonic()
        _persist_collection_status(
            connection,
            "dexscreener",
            "market_data",
            snapshot_id,
            mint,
            outcome,
            source_observation["attempted_at"],
            provider_observed_at=(
                source_row[0] if outcome == "success_with_data" and source_row
                else source_observation["attempted_at"]
                if outcome in {"success_empty", "partial_result"}
                else None
            ),
            pages=1 if outcome not in {"request_failure", "invalid_response"} else 0,
            records=source_observation.get("records", 0),
            error=source_observation.get("error"),
            details=status_details,
        )
        profile["collection_status_ms"] = (
            time.monotonic() - status_started
        ) * 1000
    if not watched:
        return snapshot, False
    snapshot_id = snapshot[0] if snapshot is not None else None
    row = (
        connection.execute(
            """SELECT found,market_source_ts,price_usd,market_cap_usd
            FROM snapshots WHERE id=?""",
            (snapshot_id,),
        ).fetchone()
        if snapshot_id is not None
        else None
    )
    if row is not None and _observation_is_usable(row):
        _mark_watch_success_impl(connection, mint, row["market_source_ts"])
        return snapshot, True
    _mark_watch_failure(
        connection,
        [mint],
        datetime.now(timezone.utc),
        "snapshot_missing_valid_utc_price_or_market_cap",
        watch_settings,
        commit=False,
    )
    return snapshot, False


def _persist_mint_snapshot_with_retry(
    connection, persist, *, mint, pass_started_at,
):
    try:
        return run_write_transaction(
            connection,
            "persist_snapshot",
            persist,
            component="collector",
            max_attempts=3,
            base_delay=0.05,
        )
    except sqlite3.OperationalError as error:
        error.hunter_snapshot_retry_attempts = getattr(
            error, "hunter_retry_count", 0
        )
        raise


def _watch_mint_is_due(
    successful_at, retry_at, now, decision_records, interval_seconds
):
    if retry_at is not None and now < retry_at:
        return False
    needs_first_observation = False
    for record in decision_records:
        decision = _valid_utc_timestamp(record["decision_ts"])
        if decision is not None and (
            successful_at is None or successful_at <= decision
        ):
            needs_first_observation = True
            break
    return needs_first_observation or (
        successful_at is not None
        and (now - successful_at).total_seconds() >= interval_seconds
    )


def _timing_hold_is_due(next_observation_at, now):
    due_at = _valid_utc_timestamp(next_observation_at)
    return due_at is not None and due_at <= now + timedelta(
        seconds=COLLECTOR_POLL_INTERVAL_SECONDS
    )


def _select_due_mints(
    watched_due, regular_due, maximum_per_pass, ordinary_reserve
):
    reserve = min(ordinary_reserve, maximum_per_pass // 5)
    watch_slots = (
        maximum_per_pass - reserve if regular_due else maximum_per_pass
    )
    selected_watched = [item[2] for item in watched_due[:watch_slots]]
    selected_regular = regular_due[
        :maximum_per_pass - len(selected_watched)
    ]
    if len(selected_regular) < reserve:
        additional = min(
            len(watched_due) - len(selected_watched),
            maximum_per_pass - len(selected_watched) - len(selected_regular),
        )
        selected_watched.extend(
            item[2]
            for item in watched_due[
                len(selected_watched):len(selected_watched) + additional
            ]
        )
    return selected_watched, selected_regular


def _select_timing_hold_mints(timing_hold_due, priority_capacity):
    return timing_hold_due[:max(0, priority_capacity)]


def _valid_observation_times(connection, mint, decision_ts):
    rows = connection.execute(
        """SELECT market_source_ts,price_usd,market_cap_usd,found
        FROM snapshots
        WHERE mint=? AND found=1 AND datetime(market_source_ts)>datetime(?)
        ORDER BY datetime(market_source_ts),id""",
        (mint, decision_ts),
    )
    return [
        row["market_source_ts"]
        for row in rows
        if _observation_is_usable(row)
    ]


def _check_watch_coverage(connection, watch_candidates, now, settings):
    coverage_updates = []
    successful_updates = []
    for mint, records in watch_candidates.items():
        reports = []
        latest_observation = None
        for record in records:
            observation_times = _valid_observation_times(
                connection, mint, record["decision_ts"]
            )
            parsed_times = [
                _valid_utc_timestamp(value) for value in observation_times
            ]
            observed = max(
                (value for value in parsed_times if value is not None),
                default=None,
            )
            if (
                observed is not None
                and (
                    latest_observation is None
                    or observed > latest_observation
                )
            ):
                latest_observation = observed
            reports.append(
                {
                    "snapshot_id": record["snapshot_id"],
                    "decision_ts": record["decision_ts"],
                    **_observation_gap_report(
                        record["decision_ts"],
                        observation_times,
                        record["horizon_minutes"],
                        settings["max_observation_gap_minutes"],
                        checked_at=now,
                    ),
                }
            )
        breached = [
            report for report in reports
            if report["status"] == "gap_exceeded"
        ]
        if breached:
            coverage_updates.append(
                (
                    json.dumps(breached, separators=(",", ":")),
                    now.isoformat(),
                    mint,
                )
            )
        if latest_observation is not None:
            successful_updates.append(
                (latest_observation.isoformat(), mint)
            )

    # Evaluate all observation gaps before opening a write transaction. The
    # reads and gap calculations can scale with the number of pending callouts;
    # keep only the final state updates inside the coordinated writer lock.
    if coverage_updates or successful_updates:
        def persist_coverage():
            for reason_json, updated_at, mint in coverage_updates:
                connection.execute(
                    """UPDATE callout_observation_watch_state
                    SET coverage_status='gap_exceeded',coverage_reason=?,updated_at=?
                    WHERE mint=? AND coverage_status!='gap_exceeded'""",
                    (reason_json, updated_at, mint),
                )
            for successful_at, mint in successful_updates:
                _mark_watch_success(connection, mint, successful_at)

        run_write_transaction(
            connection,
            "persist_callout_watch_coverage",
            persist_coverage,
            component="collector",
        )


def pair_market_values(
    connection, mint, pair, ts, feature_settings, *, _profile=None,
):
    """Attach Hunter's collection timestamp, not an unverified provider time."""
    txns = pair.get("txns")
    txns = txns if isinstance(txns, dict) else {}
    volume = pair.get("volume")
    volume = volume if isinstance(volume, dict) else {}
    price_change = pair.get("priceChange")
    price_change = price_change if isinstance(price_change, dict) else {}
    liquidity = pair.get("liquidity")
    liquidity = liquidity if isinstance(liquidity, dict) else {}

    values = {
        "market_cap_usd": numeric_value(pair.get("marketCap")),
        "fdv_usd": numeric_value(pair.get("fdv")),
        "volume_m5_usd": numeric_value(volume.get("m5")),
        "volume_h1_usd": numeric_value(volume.get("h1")),
        "volume_h4_usd": numeric_value(volume.get("h4")),
        "volume_h6_usd": numeric_value(volume.get("h6")),
        "volume_h24_usd": numeric_value(volume.get("h24")),
        "price_change_m5_pct": numeric_value(price_change.get("m5")),
        "price_change_h1_pct": numeric_value(price_change.get("h1")),
        "price_change_h4_pct": numeric_value(price_change.get("h4")),
        "price_change_h6_pct": numeric_value(price_change.get("h6")),
        "price_change_h24_pct": numeric_value(price_change.get("h24")),
        "buys_h1": integer_value((txns.get("h1") or {}).get("buys"))
        if isinstance(txns.get("h1"), dict) else None,
        "sells_h1": integer_value((txns.get("h1") or {}).get("sells"))
        if isinstance(txns.get("h1"), dict) else None,
        "buys_m5": integer_value((txns.get("m5") or {}).get("buys"))
        if isinstance(txns.get("m5"), dict) else None,
        "sells_m5": integer_value((txns.get("m5") or {}).get("sells"))
        if isinstance(txns.get("m5"), dict) else None,
        "buys_h24": integer_value((txns.get("h24") or {}).get("buys"))
        if isinstance(txns.get("h24"), dict) else None,
        "sells_h24": integer_value((txns.get("h24") or {}).get("sells"))
        if isinstance(txns.get("h24"), dict) else None,
        "buys_h4": integer_value((txns.get("h4") or {}).get("buys"))
        if isinstance(txns.get("h4"), dict) else None,
        "sells_h4": integer_value((txns.get("h4") or {}).get("sells"))
        if isinstance(txns.get("h4"), dict) else None,
        "buys_h6": integer_value((txns.get("h6") or {}).get("buys"))
        if isinstance(txns.get("h6"), dict) else None,
        "sells_h6": integer_value((txns.get("h6") or {}).get("sells"))
        if isinstance(txns.get("h6"), dict) else None,
        "txns_m5": None,
        "txns_h1": None,
        "txns_h4": None,
        "txns_h6": None,
        "txns_h24": None,
        "liquidity_to_market_cap": None,
        "liquidity_change_m5_pct": None,
        "liquidity_change_h1_pct": None,
        "liquidity_change_h6_pct": None,
        "liquidity_change_h24_pct": None,
        "pool_age_minutes": None,
        "token_age_minutes": None,
        "price_return_m1_pct": None,
        "price_return_m5_pct": None,
        "price_return_h1_pct": None,
        "price_return_h6_pct": None,
        "price_return_h24_pct": None,
        "price_volatility_m5_pct": None,
        "price_volatility_h1_pct": None,
        "price_volatility_h6_pct": None,
        "price_volatility_h24_pct": None,
        "max_drawdown_m5_pct": None,
        "max_drawdown_h1_pct": None,
        "max_drawdown_h6_pct": None,
        "max_drawdown_h24_pct": None,
        "volume_acceleration_m5_vs_h1": None,
        "volume_acceleration_h1_vs_h6": None,
        "volume_acceleration_h6_vs_h24": None,
        "volume_to_market_cap_h24": None,
        "price_volume_divergence_h1": None,
        "abnormal_price_jump_m5": None,
        "prolonged_flat_minutes": None,
        "gt_buyers_h6": None,
        "gt_sellers_h6": None,
        "gt_stats_observed_at": None,
        "market_source": str(pair.get("_provider") or "dexscreener"),
        "market_source_ts": str(
            pair.get("_provider_response_received_at") or ts
        ),
        "market_data_status": None,
        "market_coverage_json": None,
    }
    for period, target in (
        ("m5", "txns_m5"),
        ("h1", "txns_h1"),
        ("h4", "txns_h4"),
        ("h6", "txns_h6"),
        ("h24", "txns_h24"),
    ):
        period_values = txns.get(period)
        if isinstance(period_values, dict):
            buys = integer_value(period_values.get("buys"))
            sells = integer_value(period_values.get("sells"))
            if (
                buys is not None and sells is not None
                and buys >= 0 and sells >= 0
            ):
                values[target] = buys + sells

    pair_created_at_ms = integer_value(pair.get("pairCreatedAt"))
    try:
        observed_at = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        if pair_created_at_ms is not None:
            values["pool_age_minutes"] = max(
                0.0,
                (observed_at.timestamp() - pair_created_at_ms / 1000) / 60,
            )
    except (AttributeError, ValueError):
        pass

    pair_address = pair.get("pairAddress")
    history = []
    history_started = time.monotonic()
    if isinstance(pair_address, str) and pair_address:
        history = connection.execute(
            """SELECT ts, price_usd, liquidity_usd, volume_h1_usd
            FROM snapshots
            WHERE mint = ? AND pair_address = ? AND found = 1
            ORDER BY ts DESC, id DESC
            LIMIT 1500""",
            (mint, pair_address),
        ).fetchall()
    if _profile is not None:
        _profile["history_query_ms"] = (
            time.monotonic() - history_started
        ) * 1000
        _profile["history_rows"] = len(history)
    metric_started = time.monotonic()
    history.reverse()
    derived = derive_market_metrics(
        {
            "ts": ts,
            "price_usd": parse_price_usd(pair),
            "liquidity_usd": numeric_value(liquidity.get("usd")),
            "market_cap_usd": values["market_cap_usd"],
            "volume_m5_usd": values["volume_m5_usd"],
            "volume_h1_usd": values["volume_h1_usd"],
            "volume_h6_usd": values["volume_h6_usd"],
            "volume_h24_usd": values["volume_h24_usd"],
        },
        history,
        feature_settings,
    )
    if _profile is not None:
        _profile["metric_derivation_ms"] = (
            time.monotonic() - metric_started
        ) * 1000
    values.update(derived)
    required_values = (
        parse_price_usd(pair),
        numeric_value(liquidity.get("usd")),
        values["market_cap_usd"],
    )
    values["market_data_status"] = (
        "complete" if all(
            value is not None and value > 0 for value in required_values
        )
        else "partial"
    )
    provider_name = str(pair.get("_provider") or "dexscreener")
    provider_coverage = {
        "price_usd": parse_price_usd(pair),
        "liquidity_usd": numeric_value(liquidity.get("usd")),
        "legacy_mcap": numeric_value(parse_mcap(pair)),
        "market_cap_usd": values["market_cap_usd"],
        "fdv_usd": values["fdv_usd"],
        "token_age_minutes": values["token_age_minutes"],
        "pair_created_at_ms": pair_created_at_ms,
    }
    if provider_name == "solana_tracker":
        provider_coverage.update({
            "provider_response_received_at": pair.get(
                "_provider_response_received_at"
            ),
            "price_change_m5_method": pair.get(
                "_hunter_price_change_source"
            ),
            "price_change_windows_observed_at": pair.get(
                "_hunter_price_change_observed_at"
            ),
            "price_change_window_sources": pair.get(
                "_hunter_price_change_window_sources"
            ),
            "price_change_window_error": pair.get(
                "_hunter_price_change_error"
            ),
            "price_change_window_observed_at": pair.get(
                "_hunter_price_change_observed_at"
            ),
            "market_stats_status": pair.get("_provider_stats_status"),
            "market_stats_error": pair.get("_provider_stats_error"),
            "fdv_calculation": pair.get("_fdv_method"),
        })
    provider_fields = (
        "volume_m5_usd",
        "volume_h1_usd",
        "volume_h4_usd",
        "volume_h6_usd",
        "volume_h24_usd",
        "price_change_m5_pct",
        "price_change_h1_pct",
        "price_change_h4_pct",
        "price_change_h6_pct",
        "buys_h1",
        "sells_h1",
        "buys_m5",
        "sells_m5",
        "buys_h24",
        "sells_h24",
        "buys_h4",
        "sells_h4",
        "buys_h6",
        "sells_h6",
        "txns_m5",
        "txns_h1",
        "txns_h4",
        "txns_h6",
        "txns_h24",
    )
    provider_coverage.update(
        {name: values[name] for name in provider_fields}
    )
    unsupported_fields = []
    if provider_name == "solana_tracker":
        unsupported_fields.extend(
            name for name in (
                "volume_h6_usd", "price_change_h6_pct", "buys_h6",
                "sells_h6", "txns_h6",
            ) if values.get(name) is None
        )
    present_fields = [
        name for name, value in provider_coverage.items() if value is not None
    ]
    values["market_coverage_json"] = json.dumps(
        {
        "provider": provider_name,
            "present_fields": present_fields,
            "missing_fields": [
                name for name, value in provider_coverage.items()
                if value is None
            ],
            "unsupported_fields": unsupported_fields,
            "derived_fields_present": [
                name for name in (
                    "pool_age_minutes",
                    "liquidity_to_market_cap",
                    "liquidity_change_m5_pct",
                    "liquidity_change_h1_pct",
                    "liquidity_change_h6_pct",
                    "liquidity_change_h24_pct",
                    "price_return_m1_pct",
                    "price_return_m5_pct",
                    "price_return_h1_pct",
                    "price_return_h6_pct",
                    "price_return_h24_pct",
                    "price_volatility_m5_pct",
                    "price_volatility_h1_pct",
                    "price_volatility_h6_pct",
                    "price_volatility_h24_pct",
                    "max_drawdown_m5_pct",
                    "max_drawdown_h1_pct",
                    "max_drawdown_h6_pct",
                    "max_drawdown_h24_pct",
                    "volume_acceleration_m5_vs_h1",
                    "volume_acceleration_h1_vs_h6",
                    "volume_acceleration_h6_vs_h24",
                    "volume_to_market_cap_h24",
                    "price_volume_divergence_h1",
                    "abnormal_price_jump_m5",
                    "prolonged_flat_minutes",
                )
                if values[name] is not None
            ],
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return values


def snapshot_pass(
    stop_event,
    dex_last_call,
    dex_pause_state,
    feature_settings=None,
    watch_settings=None,
    db_path=DB_PATH,
):
    watch_settings = watch_settings or _load_watch_settings()
    started = time.monotonic()
    started_at = utc_now()
    stage_seconds = {
        "candidate_scheduling": 0.0,
        "provider_fetch": 0.0,
        "snapshot_persistence": 0.0,
    }
    scheduling_started = time.monotonic()
    timing_settings = _callout_timing_settings()
    connection = None
    candidate_count = 0
    due_count = 0
    scheduled_mints = 0
    snapshots_written = 0
    data_snapshots_persisted = 0
    dex_requests = 0
    provider_attempted_mints = 0
    provider_fetched_mints = 0
    provider_failed_mints = 0
    persistence_failures = 0
    persistence_retry_attempts = 0
    deferred_mints = 0
    skipped_not_due = 0
    skipped_excluded = 0
    skipped_capacity = 0
    dex_empty_batches = 0
    dex_429_count = 0
    dex_error_count = 0
    callout_watch_mints = 0
    callout_watch_due = 0
    callout_watch_skipped_due_to_cap = 0
    callout_watch_selected = 0
    callout_watch_requested = 0
    callout_watch_observed = 0
    callout_watch_failed = 0
    scheduled_migrations = 0
    scheduled_callout_watches = 0
    scheduled_priority_candidates = 0
    scheduled_regular_candidates = 0
    skipped_migrations_capacity = 0
    skipped_priority_capacity = 0
    skipped_regular_capacity = 0
    dormant_below_market_cap = 0
    snapshots_pruned = 0
    new_pool_snapshots = []
    priority_migration_snapshot_returned = False

    def make_result(pass_status, pass_reason):
        finished_at = time.monotonic()
        return {
            "pass_status": pass_status,
            "pass_reason": pass_reason,
            "started_at": started_at,
            "completed_at": utc_now(),
            "candidate_count": candidate_count,
            "due_mints": due_count,
            "scheduled_mints": scheduled_mints,
            "skipped_not_due": skipped_not_due,
            "skipped_excluded": skipped_excluded,
            "skipped_capacity": skipped_capacity,
            "deferred_mints": deferred_mints,
            "provider_attempted_mints": provider_attempted_mints,
            "provider_fetched_mints": provider_fetched_mints,
            "provider_failed_mints": provider_failed_mints,
            "persistence_failures": persistence_failures,
            "persistence_retry_attempts": persistence_retry_attempts,
            "snapshots_written": snapshots_written,
            "data_snapshots_persisted": data_snapshots_persisted,
            "skip_reasons": {
                "not_due_or_ineligible": skipped_not_due,
                "tracking_excluded": skipped_excluded,
                "pass_capacity": skipped_capacity,
                "deferred": {
                    "count": deferred_mints,
                    "reason": pass_reason if deferred_mints else None,
                },
            },
            "stage_seconds": dict(stage_seconds),
            "dex_requests": dex_requests,
            "dex_empty_batches": dex_empty_batches,
            "dex_429_count": dex_429_count,
            "dex_error_count": dex_error_count,
            "callout_watch_mints": callout_watch_mints,
            "callout_watch_due": callout_watch_due,
            "callout_watch_skipped_due_to_cap": callout_watch_skipped_due_to_cap,
            "callout_watch_selected": callout_watch_selected,
            "callout_watch_requested": callout_watch_requested,
            "callout_watch_observed": callout_watch_observed,
            "callout_watch_failed": callout_watch_failed,
            "scheduled_migrations": scheduled_migrations,
            "scheduled_callout_watches": scheduled_callout_watches,
            "scheduled_priority_candidates": scheduled_priority_candidates,
            "scheduled_regular_candidates": scheduled_regular_candidates,
            "skipped_migrations_capacity": skipped_migrations_capacity,
            "skipped_priority_capacity": skipped_priority_capacity,
            "skipped_regular_capacity": skipped_regular_capacity,
            "dormant_below_market_cap": dormant_below_market_cap,
            "snapshots_pruned": snapshots_pruned,
            "new_pool_snapshots": new_pool_snapshots,
            "snapshot_pass_seconds": finished_at - started,
            "finished_at": finished_at,
        }

    try:
        connection = connect(db_path)
        connection.row_factory = sqlite3.Row
        connection.execute(
            f"PRAGMA busy_timeout = {SQLITE_RUNTIME_BUSY_TIMEOUT_MS}"
        )
        watch_state_ready = connection.execute(
            """SELECT 1 FROM sqlite_master
            WHERE type='table' AND name='callout_observation_watch_state'"""
        ).fetchone()
        if watch_state_ready is None:
            raise RuntimeError(
                "Hunter callout-observation schema must be initialized before "
                "collector outcome scheduling."
            )
        now = datetime.now(timezone.utc)
        snapshots_pruned = _prune_unreferenced_snapshots(
            connection, now, timing_settings
        )
        # Keep retention cleanup atomic, but do not hold its writer transaction
        # open while the full candidate scheduling pass runs.
        if connection.in_transaction:
            connection.commit()
        pending_migration_mints = _enqueue_pending_migration_candidates(
            connection, now
        )
        migration_due_mints = {
            row[0]
            for row in connection.execute(
                """SELECT DISTINCT mint
                FROM pumpportal_migration_event_inbox
                WHERE processing_status='pending' AND mint IS NOT NULL
                  AND (next_discovery_at IS NULL
                       OR datetime(next_discovery_at)<=datetime(?))
                  AND NOT EXISTS (
                    SELECT 1 FROM snapshots market
                    WHERE market.mint=pumpportal_migration_event_inbox.mint
                      AND (
                        market.pair_address=pumpportal_migration_event_inbox.pool
                        OR (
                          market.market_source='solana_tracker'
                          AND EXISTS (
                            SELECT 1 FROM migration_enrichment_jobs job
                            WHERE job.event_id=pumpportal_migration_event_inbox.event_id
                              AND job.market_pool_id=market.pair_address
                          )
                        )
                      )
                      AND market.found=1
                      AND market.market_source='solana_tracker'
                      AND datetime(market.ts)>=
                          datetime(pumpportal_migration_event_inbox.received_at)
                  )""",
                (now.isoformat(),),
            )
        }
        migration_due_priority = {
            row["mint"]: row["latest_received_at"]
            for row in connection.execute(
                """SELECT mint,MAX(received_at) AS latest_received_at
                FROM pumpportal_migration_event_inbox
                WHERE processing_status='pending' AND mint IS NOT NULL
                  AND (next_discovery_at IS NULL
                       OR datetime(next_discovery_at)<=datetime(?))
                GROUP BY mint""",
                (now.isoformat(),),
            )
        }
        candidates = connection.execute(
            "SELECT mint, first_seen_at, last_pool_seen_at FROM candidates"
        ).fetchall()
        candidate_count = len(candidates)
        timing_holds = {
            row["mint"]: row["next_observation_at"]
            for row in connection.execute(
                "SELECT mint,next_observation_at FROM callout_timing_holds"
            )
        }
        migration_event_priority = {
            row["mint"]: row["received_at"]
            for row in connection.execute(
                """SELECT mint,MAX(received_at) AS received_at
                FROM pumpportal_migration_event_inbox
                WHERE processing_status='pending' AND mint IS NOT NULL
                GROUP BY mint"""
            )
        }
        # Verified migration candidates must preempt every regular candidate,
        # including candidates that were already in the active queue when the
        # migration stream delivered its event.
        candidates.sort(
            key=lambda candidate: (
                migration_event_priority.get(candidate[0]) is None,
                migration_event_priority.get(candidate[0])
                or candidate[2] or candidate[1] or "",
                candidate[0],
            ),
        )
        watched_mints = _callout_observation_watch_mints(connection, now)
        callout_watch_mints = len(watched_mints)
        _ensure_callout_watch_states(connection, watched_mints, now)
        _check_watch_coverage(
            connection, watched_mints, now, watch_settings
        )
        watch_state = {
            row["mint"]: row
            for row in connection.execute(
                """SELECT mint,last_successful_observation_ts,
                          next_attempt_at,consecutive_failures
                FROM callout_observation_watch_state"""
            )
        }
        watched_due = []
        regular_due = []
        accelerated_due = []
        due_migration_mints = []
        pre_pool_due = []
        timing_hold_due = []
        timing_hold_watched_due = set()
        migration_queue_check_at = time.monotonic()
        for mint, first_seen_at, last_pool_seen_at in candidates:
            if stop_event.is_set():
                break
            if time.monotonic() >= migration_queue_check_at:
                migration_queue_check_at = time.monotonic() + 1.0
                refresh_now = datetime.now(timezone.utc)
                fresh_migration_rows = connection.execute(
                    """SELECT mint,MAX(received_at) AS received_at
                    FROM pumpportal_migration_event_inbox
                    WHERE processing_status='pending' AND mint IS NOT NULL
                      AND (next_discovery_at IS NULL
                           OR datetime(next_discovery_at)<=datetime(?))
                      AND NOT EXISTS (
                        SELECT 1 FROM snapshots market
                        WHERE market.mint=pumpportal_migration_event_inbox.mint
                          AND (
                            market.pair_address=pumpportal_migration_event_inbox.pool
                            OR (
                              market.market_source='solana_tracker'
                              AND EXISTS (
                                SELECT 1 FROM migration_enrichment_jobs job
                                WHERE job.event_id=pumpportal_migration_event_inbox.event_id
                                  AND job.market_pool_id=market.pair_address
                              )
                            )
                          )
                          AND market.found=1
                          AND market.market_source='solana_tracker'
                          AND datetime(market.ts)>=
                              datetime(pumpportal_migration_event_inbox.received_at)
                      )
                    GROUP BY mint
                    ORDER BY received_at DESC,mint""",
                    (refresh_now.isoformat(),),
                ).fetchall()
                newly_due_migrations = [
                    row for row in fresh_migration_rows
                    if row["mint"] not in migration_due_mints
                ]
                if newly_due_migrations:
                    _enqueue_pending_migration_candidates(
                        connection, refresh_now
                    )
                    migration_due_mints.update(
                        row["mint"] for row in newly_due_migrations
                    )
                    for row in newly_due_migrations:
                        migration_due_priority[row["mint"]] = row["received_at"]
                    # Stop spending time classifying ordinary candidates;
                    # the fetch phase will put these migrations first.
                    break
            watched = mint in watched_mints
            pending_migration = mint in migration_event_priority
            # Only active post-callout outcome watches may continue beyond a
            # candidate's one-hour/$100k tracking cutoff.
            if not watched and _candidate_tracking_stop_reason(
                connection, mint, now
            ):
                continue
            if mint in timing_holds and _timing_hold_is_due(
                timing_holds[mint], now
            ) and not pending_migration:
                timing_hold_due.append(mint)
                if watched:
                    timing_hold_watched_due.add(mint)
                continue
            if pending_migration:
                if mint in migration_due_mints:
                    due_migration_mints.append(mint)
                # Pending migrations bypass ordinary age, cap, cooldown,
                # timing-hold, watch, and exclusion scheduling. They still
                # must receive an exact-mint market snapshot before callout.
                continue
            if watched:
                state = watch_state.get(mint)
                successful = _valid_utc_timestamp(
                    state["last_successful_observation_ts"]
                    if state is not None
                    else None
                )
                retry_at = _valid_utc_timestamp(
                    state["next_attempt_at"]
                    if state is not None
                    else None
                )
                is_due = _watch_mint_is_due(
                    successful,
                    retry_at,
                    now,
                    watched_mints[mint],
                    watch_settings["observation_interval_seconds"],
                )
                if is_due:
                    watched_due.append(
                        (
                            successful or datetime.min.replace(
                                tzinfo=timezone.utc
                            ),
                            min(
                                record["decision_ts"]
                                for record in watched_mints[mint]
                            ),
                            mint,
                        )
                    )
                continue
            retry_delay = _dexscreener_failure_retry_delay(connection, mint)
            if retry_delay is not None:
                latest = connection.execute(
                    "SELECT ts FROM snapshots WHERE mint=? "
                    "ORDER BY ts DESC,id DESC LIMIT 1",
                    (mint,),
                ).fetchone()
                last_attempt = (
                    _valid_utc_timestamp(latest["ts"])
                    if latest is not None else None
                )
                if (
                    last_attempt is None
                    or (now - last_attempt).total_seconds() >= retry_delay
                ):
                    accelerated_due.append(mint)
                continue
            if mint in timing_holds:
                continue
            if last_pool_seen_at is None:
                first_seen = _valid_utc_timestamp(first_seen_at)
                if first_seen is None:
                    continue
                interval = max(
                    1,
                    int(timing_settings.get(
                            "pre_pool_observation_interval_seconds", 15
                    )),
                )
            else:
                pool_seen_at = _valid_utc_timestamp(last_pool_seen_at)
                if pool_seen_at is None:
                    continue
                age = (now - pool_seen_at).total_seconds()
                if _candidate_needs_fast_observation(
                    connection, mint, timing_settings
                ):
                    interval = max(
                        1,
                        int(timing_settings.get(
                            "accelerated_observation_interval_seconds", 60
                        )),
                    )
                elif 0 <= age < 30 * 60:
                    interval = 60
                else:
                    interval = 5 * 60
            latest = connection.execute(
                "SELECT ts FROM snapshots WHERE mint = ? ORDER BY ts DESC LIMIT 1",
                (mint,),
            ).fetchone()
            latest_is_due = latest is None or (
                now - datetime.fromisoformat(latest[0])
            ).total_seconds() >= interval
            if latest_is_due:
                if last_pool_seen_at is None:
                    pre_pool_due.append(mint)
                elif _candidate_needs_fast_observation(
                    connection, mint, timing_settings
                ):
                    accelerated_due.append(mint)
                else:
                    regular_due.append(mint)

        watched_due.sort(key=lambda item: (item[0], item[1], item[2]))
        pump_priorities = {
            mint: _candidate_pump_priority(connection, mint, timing_settings)
            for mint in accelerated_due
        }

        def pump_priority_key(mint):
            priority = pump_priorities[mint]
            return (priority is None, -(priority or 0.0))

        accelerated_due.sort(key=pump_priority_key)
        due_migration_mints = sorted(
            set(due_migration_mints),
            key=lambda mint: (
                migration_due_priority.get(mint) or "",
                mint,
            ),
            reverse=True,
        )
        callout_watch_due = len(watched_due) + len(timing_hold_watched_due)
        maximum_per_pass = min(
            1500,
            max(1, int(timing_settings.get("maximum_per_pass", 1500))),
        )
        migration_count = len(due_migration_mints)
        due_count = (
            len(watched_due) + len(regular_due) + len(accelerated_due)
            + len(pre_pool_due) + len(timing_hold_due)
            + migration_count
        )
        migration_limit = min(MIGRATION_FIRST_BATCH_SIZE, maximum_per_pass)
        selected_migrations = due_migration_mints[:migration_limit]
        remaining_after_migration = max(
            0, maximum_per_pass - len(selected_migrations)
        )
        ordinary_reserve = max(
            0,
            int(watch_settings.get(
                "ordinary_mint_reserve_per_pass",
                ORDINARY_MINT_RESERVE_PER_PASS,
            )),
        )
        regular_reserve = min(
            len(regular_due),
            ordinary_reserve,
            maximum_per_pass // 5,
        )
        selected_timing_holds = _select_timing_hold_mints(
            timing_hold_due, remaining_after_migration
        )
        priority_capacity = max(
            0,
            remaining_after_migration - regular_reserve
            - len(selected_timing_holds),
        )
        selected_watched_due, selected_accelerated_due = _select_due_mints(
            watched_due,
            pre_pool_due + accelerated_due,
            priority_capacity,
            0,
        )
        remaining_capacity = max(
            0, maximum_per_pass - len(selected_migrations)
            - len(selected_timing_holds) - len(selected_watched_due)
            - len(selected_accelerated_due)
        )
        selected_regular_due = regular_due[:remaining_capacity]
        unselected_migrations = due_migration_mints[len(selected_migrations):]
        spare_capacity = max(
            0,
            maximum_per_pass - len(selected_migrations)
            - len(selected_timing_holds)
            - len(selected_watched_due) - len(selected_accelerated_due)
            - len(selected_regular_due),
        )
        if spare_capacity and unselected_migrations:
            selected_migrations.extend(
                unselected_migrations[:spare_capacity]
            )
        scheduled_migrations = len(selected_migrations)
        scheduled_priority_candidates = (
            len(selected_timing_holds) + len(selected_accelerated_due)
        )
        scheduled_regular_candidates = len(selected_regular_due)
        skipped_migrations_capacity = max(
            0, migration_count - scheduled_migrations
        )
        skipped_priority_capacity = max(
            0,
            len(timing_hold_due) + len(pre_pool_due) + len(accelerated_due)
            - scheduled_priority_candidates,
        )
        skipped_regular_capacity = max(
            0, len(regular_due) - scheduled_regular_candidates
        )
        callout_watch_selected = (
            len(selected_watched_due)
            + len(set(selected_timing_holds) & timing_hold_watched_due)
        )
        scheduled_callout_watches = callout_watch_selected
        callout_watch_skipped_due_to_cap = max(
            0, callout_watch_due - callout_watch_selected
        )
        due = (
            selected_migrations
            + selected_timing_holds
            + selected_watched_due
            + selected_accelerated_due
            + selected_regular_due
        )
        due = due[:maximum_per_pass]
        scheduled_migration_mints = set(selected_migrations)
        scheduled_mints = len(due)
        skipped_not_due = max(
            0, candidate_count - due_count - skipped_excluded
        )
        skipped_capacity = max(0, due_count - scheduled_mints)
        # Candidate/watch scheduling above performs writes. Commit them before
        # any provider request so SQLite's writer lock is not held over I/O.
        connection.commit()
        stage_seconds["candidate_scheduling"] = (
            time.monotonic() - scheduling_started
        )
        if time.monotonic() < dex_pause_state["paused_until"]:
            deferred_mints = scheduled_mints
            return make_result("deferred", "dexscreener_cooldown")

        cycle_ts = utc_now()
        with httpx.Client(timeout=20.0, follow_redirects=True) as client:
            pending_queue = list(due)
            attempted_mints = set()
            known_migration_mints = set(migration_event_priority)
            next_candidate_priority_refresh = time.monotonic()
            while True:
                if stop_event.is_set():
                    break
                # Migrations can arrive while this pass is draining a large
                # ordinary queue. Re-read the durable inbox between provider
                # batches so a newly migrated token jumps ahead immediately
                # after the in-flight batch, instead of waiting for the next
                # full snapshot pass.
                refresh_now = datetime.now(timezone.utc)
                fresh_migration_rows = connection.execute(
                    """SELECT mint,MAX(received_at) AS received_at
                    FROM pumpportal_migration_event_inbox
                    WHERE processing_status='pending' AND mint IS NOT NULL
                      AND (next_discovery_at IS NULL
                           OR datetime(next_discovery_at)<=datetime(?))
                    GROUP BY mint
                    ORDER BY received_at DESC,mint""",
                    (refresh_now.isoformat(),),
                ).fetchall()
                fresh_migrations = [
                    row["mint"] for row in fresh_migration_rows
                    if row["mint"] not in attempted_mints
                    and not _candidate_tracking_stop_reason(
                        connection, row["mint"], refresh_now
                    )
                ]
                newly_seen_migrations = (
                    set(fresh_migrations) - known_migration_mints
                )
                if newly_seen_migrations:
                    _enqueue_pending_migration_candidates(
                        connection, refresh_now
                    )
                    connection.commit()
                    known_migration_mints.update(newly_seen_migrations)
                if fresh_migrations:
                    # Remove duplicates and place the newest due migrations
                    # at the front. Keep the pass capacity bounded; any
                    # displaced ordinary mints remain due for the next pass.
                    pending_queue = fresh_migrations + [
                        mint for mint in pending_queue
                        if mint not in fresh_migrations
                    ]
                    remaining_capacity = max(
                        0, maximum_per_pass - len(attempted_mints)
                    )
                    pending_queue = pending_queue[:remaining_capacity]
                    migration_due_mints.update(fresh_migrations)
                    scheduled_migration_mints.update(
                        mint for mint in fresh_migrations
                        if mint in pending_queue
                    )
                    scheduled_migrations = len(scheduled_migration_mints)
                    due_count = max(
                        due_count, len(attempted_mints) + len(pending_queue)
                    )
                    scheduled_mints = max(
                        scheduled_mints,
                        len(attempted_mints) + len(pending_queue),
                    )
                # Re-read due young candidates between provider batches and
                # move them ahead without waiting for a full snapshot pass.
                # These candidates are tracked for market discovery only;
                # callouts still require verified Pump.fun migration evidence.
                if time.monotonic() >= next_candidate_priority_refresh:
                    next_candidate_priority_refresh = time.monotonic() + 3.0
                    tracking_window = max(
                        1,
                        int(timing_settings.get(
                            "pre_pool_observation_window_seconds", 3600
                        )),
                    )
                    candidate_interval = max(
                        1,
                        int(timing_settings.get(
                            "pre_pool_observation_interval_seconds", 15
                        )),
                    )
                    fresh_candidate_rows = connection.execute(
                        """SELECT c.mint
                        FROM candidates c
                        WHERE datetime(c.first_seen_at)>=datetime(?,?)
                          AND NOT EXISTS (
                              SELECT 1 FROM snapshots s
                              WHERE s.mint=c.mint
                                AND datetime(s.ts)>datetime(?,?)
                          )
                          AND NOT EXISTS (
                              SELECT 1 FROM snapshots capped
                              WHERE capped.mint=c.mint AND capped.found=1
                                AND capped.market_cap_usd>=100000
                          )
                        ORDER BY datetime(c.first_seen_at),c.mint
                        LIMIT ?""",
                        (
                            refresh_now.isoformat(),
                            f"-{tracking_window} seconds",
                            refresh_now.isoformat(),
                            f"-{candidate_interval} seconds",
                            maximum_per_pass,
                        ),
                    ).fetchall()
                    fresh_candidates = [
                        row[0] for row in fresh_candidate_rows
                        if row[0] not in attempted_mints
                        and row[0] not in watched_mints
                        and (
                            row[0] not in timing_holds
                            or _timing_hold_is_due(
                                timing_holds[row[0]], refresh_now
                            )
                        )
                        and not _candidate_tracking_stop_reason(
                            connection, row[0], refresh_now
                        )
                    ]
                    if fresh_candidates:
                        pending_queue = fresh_candidates + [
                            mint for mint in pending_queue
                            if mint not in fresh_candidates
                        ]
                        remaining_capacity = max(
                            0, maximum_per_pass - len(attempted_mints)
                        )
                        pending_queue = pending_queue[:remaining_capacity]
                        due_count = max(
                            due_count,
                            len(attempted_mints) + len(pending_queue),
                        )
                        scheduled_mints = max(
                            scheduled_mints,
                            len(attempted_mints) + len(pending_queue),
                        )
                if not pending_queue:
                    break
                migration_mint = next(
                    (mint for mint in pending_queue
                     if mint in migration_due_mints),
                    None,
                )
                if migration_mint is not None:
                    # Fetch migration events one at a time so the exact pool
                    # address can be queried first and the result can be
                    # persisted/rechecked before ordinary queue work resumes.
                    batch = [migration_mint]
                    pending_queue.remove(migration_mint)
                else:
                    batch = pending_queue[:30]
                    pending_queue = pending_queue[30:]
                attempted_mints.update(batch)
                migration_snapshot_found = False
                requested_watch_mints = [
                    mint for mint in batch if mint in watched_mints
                ]
                provider_attempted_mints += len(batch)
                dex_requests += 1
                provider_started = time.monotonic()
                migration_pool = None
                is_migration_request = len(batch) == 1 and batch[0] in migration_due_mints
                if is_migration_request:
                    migration_row = connection.execute(
                        """SELECT pool FROM pumpportal_migration_event_inbox
                        WHERE mint=? AND processing_status='pending'
                        ORDER BY datetime(received_at) DESC,event_id DESC
                        LIMIT 1""",
                        (batch[0],),
                    ).fetchone()
                    migration_pool = migration_row[0] if migration_row else None
                    request_started_at = utc_now()
                    record_stage_request(
                        connection, batch[0], "dex", request_started_at
                    )
                if requested_watch_mints:
                    requested_at = datetime.now(timezone.utc)
                    _mark_watch_request(
                        connection,
                        requested_watch_mints,
                        requested_at,
                    )
                    callout_watch_requested += len(requested_watch_mints)
                try:
                    lookup_result = (
                        dexscreener_migration_lookup(
                            client, batch[0], migration_pool, dex_last_call
                        )
                        if is_migration_request
                        else dexscreener_lookup(client, batch, dex_last_call)
                    )
                except Exception as provider_exception:
                    stage_seconds["provider_fetch"] += (
                        time.monotonic() - provider_started
                    )
                    provider_failed_mints += len(batch)
                    retry_at = utc_now()
                    for mint in batch:
                        if mint in migration_due_mints:
                            _mark_migration_discovery_attempt(
                                connection, mint, retry_at,
                                "request_failure", provider_exception,
                            )
                            next_retry = connection.execute(
                                """SELECT next_discovery_at
                                FROM pumpportal_migration_event_inbox
                                WHERE mint=? AND processing_status='pending'
                                ORDER BY datetime(received_at) DESC LIMIT 1""",
                                (mint,),
                            ).fetchone()
                            record_stage_result(
                                connection, mint, "dex", succeeded=False,
                                received_at=retry_at,
                                retry_at=next_retry[0] if next_retry else stage_retry_at(1),
                                error=provider_exception,
                            )
                    connection.commit()
                    raise
                stage_seconds["provider_fetch"] += (
                    time.monotonic() - provider_started
                )
                pairs, status, error = lookup_result
                attempted_at = utc_now()
                payload_available = getattr(
                    lookup_result, "payload_available", False
                )
                decoded_payload = getattr(
                    lookup_result, "decoded_payload", None
                )
                # Keep compatibility with existing mocked/injected 3-tuples;
                # a successful list is itself the complete decoded payload.
                if not payload_available and error is None and isinstance(pairs, list):
                    payload_available = True
                    decoded_payload = pairs
                if error is not None:
                    provider_failed_mints += len(batch)
                    status_is_http_success = (
                        isinstance(status, int) and not isinstance(status, bool)
                        and 200 <= status < 300
                    )
                    outcome = (
                        "invalid_response" if status_is_http_success
                        else "request_failure"
                    )
                    try:
                        batch_observation_id = _persist_dexscreener_batch_observation(
                            connection,
                            batch,
                            attempted_at,
                            status,
                            outcome,
                            decoded_payload=decoded_payload,
                            payload_available=payload_available,
                            error=error,
                        )
                        connection.commit()
                    except Exception:
                        persistence_failures += 1
                        raise
                    if status == 429:
                        dex_429_count += 1
                    else:
                        dex_error_count += 1
                    for mint in batch:
                        if mint in migration_due_mints:
                            _mark_migration_discovery_attempt(
                                connection, mint, attempted_at,
                                outcome, error,
                            )
                            next_retry = connection.execute(
                                """SELECT next_discovery_at
                                FROM pumpportal_migration_event_inbox
                                WHERE mint=? AND processing_status='pending'
                                ORDER BY datetime(received_at) DESC LIMIT 1""",
                                (mint,),
                            ).fetchone()
                            record_stage_result(
                                connection, mint, "dex", succeeded=False,
                                received_at=attempted_at,
                                retry_at=next_retry[0] if next_retry else stage_retry_at(1),
                                error=error,
                            )
                    for mint in batch:
                        persistence_started = time.monotonic()
                        try:
                            attempt_result, retries = (
                                _persist_mint_snapshot_with_retry(
                                    connection,
                                    lambda: _persist_mint_snapshot(
                                        connection,
                                        mint,
                                        attempted_at,
                                        [],
                                        feature_settings,
                                        mint in requested_watch_mints,
                                        watch_settings,
                                        {
                                            "outcome": outcome,
                                            "attempted_at": attempted_at,
                                            "http_status": status if isinstance(status, int) else None,
                                            "error": error,
                                            "records": 0,
                                            "details": {
                                                "batch_size": len(batch),
                                                "batch_observation_id": batch_observation_id,
                                            },
                                        },
                                    ),
                                    mint=mint,
                                    pass_started_at=started_at,
                                )
                            )
                            persistence_retry_attempts += retries
                            attempt_snapshot, _ = attempt_result
                            if attempt_snapshot is not None:
                                snapshots_written += 1
                        except Exception as persistence_error:
                            persistence_failures += 1
                            persistence_retry_attempts += getattr(
                                persistence_error,
                                "hunter_snapshot_retry_attempts",
                                0,
                            )
                            log_cycle_exception(
                                "snapshot_persistence_failed "
                                f"pass_started_at={started_at} mint={mint} "
                                f"sqlite_error="
                                f"{getattr(persistence_error, 'sqlite_errorname', None)}"
                            )
                        finally:
                            stage_seconds["snapshot_persistence"] += (
                                time.monotonic() - persistence_started
                            )
                    connection.commit()
                    if requested_watch_mints:
                        callout_watch_failed += len(requested_watch_mints)
                    dex_pause_state["paused_until"] = (
                        time.monotonic() + 60
                    )
                    _safe_print(
                        f"DexScreener batch failed (HTTP {status}): "
                        f"{_safe_error_details(error)[:200]}; paused 60s.",
                        flush=True,
                    )
                    break

                provider_fetched_mints += len(batch)
                empty_batch = not pairs
                if empty_batch and len(batch) >= 5:
                    dex_empty_batches += 1

                malformed_count = _dex_pair_response_malformed(pairs)
                batch_outcome = (
                    "success_empty" if empty_batch
                    else "partial_result" if malformed_count
                    else "success_with_data"
                )
                try:
                    batch_observation_id = _persist_dexscreener_batch_observation(
                        connection,
                        batch,
                        attempted_at,
                        status,
                        batch_outcome,
                        decoded_payload=decoded_payload,
                        payload_available=payload_available,
                    )
                    connection.commit()
                except Exception:
                    persistence_failures += 1
                    raise
                pairs_by_mint = _pairs_by_candidate(pairs, batch)
                for mint in batch:
                    outcome = None
                    persistence_started = time.monotonic()
                    try:
                        mint_pairs = pairs_by_mint.get(mint, [])
                        if mint in migration_due_mints:
                            exact_migration_pair = any(
                                _pair_matches_migration_destination(
                                    mint, pair, migration_pool
                                )
                                for pair in mint_pairs
                                if isinstance(pair, dict)
                            )
                            if exact_migration_pair:
                                record_stage_result(
                                    connection, mint, "dex", succeeded=True,
                                    received_at=attempted_at,
                                )
                        outcome = (
                            "partial_result" if malformed_count
                            else "success_with_data" if mint_pairs
                            else "success_empty"
                        )
                        snapshot_result, retries = (
                            _persist_mint_snapshot_with_retry(
                                connection,
                                lambda: _persist_mint_snapshot(
                                    connection,
                                    mint,
                                    attempted_at,
                                    mint_pairs,
                                    feature_settings,
                                    mint in requested_watch_mints,
                                    watch_settings,
                                    {
                                        "outcome": outcome,
                                        "attempted_at": attempted_at,
                                        "http_status": status if isinstance(status, int) else None,
                                        "error": None,
                                        "records": len(mint_pairs),
                                        "details": {
                                            "batch_size": len(batch),
                                            "batch_observation_id": batch_observation_id,
                                            "response_pair_count": len(pairs),
                                            "malformed_entry_count": malformed_count,
                                        },
                                    },
                                ),
                                mint=mint,
                                pass_started_at=started_at,
                            )
                        )
                        persistence_retry_attempts += retries
                        snapshot, watch_observed = snapshot_result
                    except Exception as error:
                        if outcome is None:
                            outcome = "request_failure"
                        persistence_failures += 1
                        persistence_retry_attempts += getattr(
                            error,
                            "hunter_snapshot_retry_attempts",
                            0,
                        )
                        if mint in requested_watch_mints:
                            _mark_watch_failure(
                                connection,
                                [mint],
                                datetime.now(timezone.utc),
                                f"snapshot_persistence_or_parse_error: {error}",
                                watch_settings,
                            )
                            callout_watch_failed += 1
                        log_cycle_exception(
                            "snapshot_persistence_failed "
                            f"pass_started_at={started_at} mint={mint} "
                            f"sqlite_error={getattr(error, 'sqlite_errorname', None)}"
                        )
                        if mint in migration_due_mints:
                            _mark_migration_discovery_attempt(
                                connection, mint, attempted_at, outcome, error
                            )
                            connection.commit()
                        continue
                    finally:
                        stage_seconds["snapshot_persistence"] += (
                            time.monotonic() - persistence_started
                        )
                    if snapshot is not None:
                        new_pool_snapshots.append(
                            (snapshot[0], mint, snapshot[1])
                        )
                        snapshots_written += 1
                        if mint in migration_due_mints:
                            migration_snapshot_found = bool(
                                exact_migration_pair and snapshot[1]
                            )
                        if outcome in {"success_with_data", "partial_result"}:
                            data_snapshots_persisted += 1
                    if mint in requested_watch_mints:
                        if watch_observed:
                            callout_watch_observed += 1
                        else:
                            callout_watch_failed += 1
                    if mint in migration_due_mints:
                        _mark_migration_discovery_attempt(
                            connection,
                            mint,
                            attempted_at,
                            outcome,
                            None if outcome in {"success_with_data", "partial_result"}
                            else "DexScreener returned no matching pair.",
                        )
                        if not mint_pairs or not exact_migration_pair:
                            next_retry = connection.execute(
                                """SELECT next_discovery_at
                                FROM pumpportal_migration_event_inbox
                                WHERE mint=? AND processing_status='pending'
                                ORDER BY datetime(received_at) DESC LIMIT 1""",
                                (mint,),
                            ).fetchone()
                            record_stage_result(
                                connection, mint, "dex", succeeded=False,
                                received_at=attempted_at,
                                retry_at=next_retry[0] if next_retry else stage_retry_at(1),
                                error="DexScreener has not returned the exact migration pair yet.",
                            )
                        connection.commit()
                if empty_batch and len(batch) >= 5:
                    dex_pause_state["paused_until"] = time.monotonic() + 120
                if migration_snapshot_found:
                    # Surface a usable migrated-token snapshot to the main
                    # collector loop immediately so callout eligibility and
                    # delivery do not wait for the rest of this pass backlog.
                    priority_migration_snapshot_returned = True
                    break

        deferred_mints = max(
            0, scheduled_mints - provider_attempted_mints
        )
        skipped_capacity = max(0, due_count - scheduled_mints)
        skipped_migrations_capacity = max(
            0, len(migration_due_mints) - len(scheduled_migration_mints)
        )
        if due_count == 0:
            pass_status = "completed"
            pass_reason = "no_due_candidates"
        elif persistence_failures:
            pass_status = "completed_with_errors"
            pass_reason = "persistence_failures"
        elif provider_failed_mints:
            pass_status = "completed_with_errors"
            pass_reason = "provider_request_failures"
        elif deferred_mints and priority_migration_snapshot_returned:
            pass_status = "completed"
            pass_reason = "migration_snapshot_prioritized_backlog_deferred"
        elif deferred_mints:
            pass_status = "completed_with_errors"
            pass_reason = (
                "stopped_before_all_scheduled_mints"
                if stop_event.is_set()
                else "scheduled_mints_not_attempted"
            )
        else:
            pass_status = "completed"
            pass_reason = "completed"
        return make_result(pass_status, pass_reason)
    except Exception:
        if connection is not None:
            try:
                connection.rollback()
            except sqlite3.Error:
                pass
        log_cycle_exception()
        dex_error_count += 1
        return make_result("failed", "snapshot_pass_exception")
    finally:
        if connection is not None:
            connection.close()


class SnapshotWorker:
    def __init__(self, feature_settings=None, *, enabled=True):
        self.enabled = bool(enabled)
        self.executor = ThreadPoolExecutor(max_workers=1)
        self.stop_event = Event()
        self.wake_event = Event()
        self.dex_last_call = [None]
        self.dex_pause_state = {"paused_until": 0.0}
        self.future = None
        self.next_pass_at = time.monotonic()
        self.passes_skipped = 0
        self._reported_passes_skipped = 0
        self.last_pass_seconds = None
        self.last_due_mints = 0
        self.last_snapshots_written = None
        self.last_metrics = {
            "dex_requests": 0,
            "dex_empty_batches": 0,
            "dex_429_count": 0,
            "dex_error_count": 0,
            "stage_seconds": {},
            "snapshot_pass_seconds": None,
            "snapshot_pass_status": "not_started",
            "snapshot_pass_running": False,
            "snapshot_pass_reason": None,
            "snapshot_pass_started_at": None,
            "snapshot_pass_completed_at": None,
            "candidate_count": None,
            "due_mints": None,
            "scheduled_mints": None,
            "skipped_not_due": None,
            "skipped_capacity": None,
            "deferred_mints": None,
            "provider_attempted_mints": None,
            "provider_fetched_mints": None,
            "provider_failed_mints": None,
            "persistence_failures": None,
            "persistence_retry_attempts": None,
            "data_snapshots_persisted": None,
            "skip_reasons": None,
            "passes_skipped": 0,
            "passes_skipped_delta": 0,
            "callout_watch_mints": 0,
            "callout_watch_due": 0,
            "callout_watch_skipped_due_to_cap": 0,
            "callout_watch_requested": 0,
            "callout_watch_observed": 0,
            "callout_watch_failed": 0,
            "scheduled_migrations": 0,
            "scheduled_callout_watches": 0,
            "callout_watch_skipped_due_to_cap": 0,
            "scheduled_priority_candidates": 0,
            "scheduled_regular_candidates": 0,
            "skipped_migrations_capacity": 0,
            "skipped_priority_capacity": 0,
            "skipped_regular_capacity": 0,
            "dormant_below_market_cap": 0,
            "snapshots_pruned": 0,
        }
        self.new_pool_snapshots = []
        self.feature_settings = feature_settings or {}
        self._heartbeat_reported_pass_completed_at = None

    def wake_for_new_token(self, mint=None):
        """Wake snapshots when new candidate or migration work is available."""
        self.wake_event.set()

    def poll(self):
        if not self.enabled:
            self.last_metrics["snapshot_pass_status"] = "disabled"
            self.last_metrics["snapshot_pass_running"] = False
            self.last_metrics["snapshot_pass_reason"] = (
                "market_data_provider_solana_tracker"
            )
            return dict(self.last_metrics), []
        if self.future is not None and self.future.done():
            result = self.future.result()
            self.future = None
            while self.next_pass_at <= result["finished_at"]:
                self.next_pass_at += 60
                self.passes_skipped += 1
            self.last_metrics["passes_skipped"] = self.passes_skipped
            self.last_pass_seconds = result["snapshot_pass_seconds"]
            self.last_due_mints = result["due_mints"]
            self.last_snapshots_written = result["snapshots_written"]
            self.new_pool_snapshots.extend(result["new_pool_snapshots"])
            self.last_metrics["snapshot_pass_status"] = result["pass_status"]
            self.last_metrics["snapshot_pass_reason"] = result["pass_reason"]
            self.last_metrics["snapshot_pass_started_at"] = result["started_at"]
            self.last_metrics["snapshot_pass_completed_at"] = result[
                "completed_at"
            ]
            for key, value in result.items():
                if key not in {
                    "new_pool_snapshots",
                    "finished_at",
                    "pass_status",
                    "pass_reason",
                    "started_at",
                    "completed_at",
                }:
                    self.last_metrics[key] = value
            self.last_metrics["snapshot_pass_running"] = False

        now = time.monotonic()
        if self.future is None and now < self.next_pass_at:
            # Polling normally runs every 15 seconds, while snapshot passes
            # are intentionally less frequent. Migration events and due
            # observations for young tracked tokens wake the pass early so
            # creation-time tracking and post-migration market discovery do
            # not wait for the ordinary pass timer.
            migration_connection = None
            try:
                migration_connection = connect()
                migration_connection.execute(
                    f"PRAGMA busy_timeout = {SQLITE_RUNTIME_BUSY_TIMEOUT_MS}"
                )
                now_text = utc_now()
                migration_due = migration_connection.execute(
                    """SELECT 1 FROM pumpportal_migration_event_inbox
                    WHERE processing_status='pending' AND mint IS NOT NULL
                      AND (next_discovery_at IS NULL
                           OR datetime(next_discovery_at)<=datetime(?))
                    LIMIT 1""",
                    (now_text,),
                ).fetchone()
                timing_settings = _callout_timing_settings()
                interval_seconds = max(
                    1,
                    int(timing_settings.get(
                        "pre_pool_observation_interval_seconds", 15
                    )),
                )
                tracking_window_seconds = max(
                    1,
                    int(timing_settings.get(
                        "pre_pool_observation_window_seconds", 3600
                    )),
                )
                recent_candidate_due = migration_connection.execute(
                    """SELECT 1
                    FROM candidates c
                    WHERE datetime(c.first_seen_at)>=datetime(?,?)
                      AND NOT EXISTS (
                          SELECT 1 FROM snapshots s
                          WHERE s.mint=c.mint
                            AND datetime(s.ts)>datetime(?,?)
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM snapshots capped
                          WHERE capped.mint=c.mint AND capped.found=1
                            AND capped.market_cap_usd>=100000
                      )
                    LIMIT 1""",
                    (
                        now_text, f"-{tracking_window_seconds} seconds",
                        now_text, f"-{interval_seconds} seconds",
                    ),
                ).fetchone()
                if migration_due is not None or recent_candidate_due is not None:
                    now = self.next_pass_at
            except sqlite3.Error:
                # The normal scheduler remains available if this optional
                # wake-up check cannot read the inbox during a brief DB lock.
                pass
            finally:
                if migration_connection is not None:
                    migration_connection.close()
        if now >= self.next_pass_at:
            missed_passes = 0
            while self.next_pass_at <= now:
                self.next_pass_at += 60
                missed_passes += 1
            if self.future is not None:
                self.passes_skipped += missed_passes
            elif not self.stop_event.is_set():
                self.future = self.executor.submit(
                    snapshot_pass,
                    self.stop_event,
                    self.dex_last_call,
                    self.dex_pause_state,
                    self.feature_settings,
                )
                self.last_metrics["snapshot_pass_running"] = True
                self.last_metrics["snapshot_pass_status"] = "running"
                self.last_metrics["snapshot_pass_reason"] = "pass_running"
                self.last_metrics["snapshot_pass_started_at"] = utc_now()
            self.last_metrics["passes_skipped"] = self.passes_skipped
        snapshots = self.new_pool_snapshots
        self.new_pool_snapshots = []
        metrics = dict(self.last_metrics)
        metrics["passes_skipped_delta"] = (
            self.passes_skipped - self._reported_passes_skipped
        )
        self._reported_passes_skipped = self.passes_skipped
        completed_at = metrics["snapshot_pass_completed_at"]
        if completed_at == self._heartbeat_reported_pass_completed_at:
            for key in ("dex_empty_batches", "dex_429_count", "dex_error_count"):
                metrics[key] = 0
        else:
            self._heartbeat_reported_pass_completed_at = completed_at
        return metrics, snapshots

    def close(self):
        self.stop_event.set()
        self.executor.shutdown(wait=True)
        return self.future is None or self.future.done()


def run_cycle(
    connection,
    client,
    profile_last_call=None,
    snapshot_metrics=None,
    new_pool_snapshots=None,
    pumpportal_worker=None,
    solana_tracker_worker=None,
):
    cycle_ts = utc_now()
    # PumpPortal owns discovery; Solana Tracker enriches Pump.fun creates and migrations.
    discovery = {
        "status": "disabled",
        "requests": 0,
        "records_returned": 0,
        "candidates_added": 0,
        "candidates_seen": 0,
        "malformed_records": 0,
        "error": None,
    }
    discovery_status = discovery["status"]
    request_count = discovery["requests"]
    valid_profiles = discovery["records_returned"]
    new_candidates = discovery["candidates_added"]
    overlap_count = discovery["candidates_seen"]
    error = discovery.get("error")
    http_429_count = int("HTTP 429" in (error or ""))

    if pumpportal_worker is not None:
        try:
            pumpportal_worker.associate_snapshots(
                connection, new_pool_snapshots or []
            )
        except (sqlite3.Error, ValueError) as error:
            log_cycle_exception()
            _safe_print(f"PumpPortal migration association failed: {error}", flush=True)

    snapshot_metrics = snapshot_metrics or {}
    snapshot_metrics["dex_profile_status"] = discovery_status
    snapshot_metrics["dex_profile_requests"] = request_count

    def persist_heartbeat():
        connection.execute(
            """INSERT INTO heartbeats
            (ts, dex_profile_returned, dex_profile_new, dex_profile_overlap,
             dex_profile_status, dex_profile_requests, dex_profile_429_count,
             http_429_count, dex_empty_batches, dex_429_count, dex_error_count,
             snapshot_pass_seconds, due_mints, passes_skipped,
             scheduled_migrations,scheduled_callout_watches,
             skipped_callout_watches_capacity,
             scheduled_priority_candidates,scheduled_regular_candidates,
             skipped_migrations_capacity,skipped_priority_capacity,
             skipped_regular_capacity,dormant_below_market_cap,snapshots_pruned)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                cycle_ts, valid_profiles, new_candidates, overlap_count,
                discovery_status, request_count, http_429_count,
                http_429_count, snapshot_metrics.get("dex_empty_batches", 0),
                snapshot_metrics.get("dex_429_count", 0),
                snapshot_metrics.get("dex_error_count", 0),
                snapshot_metrics.get("snapshot_pass_seconds"),
                snapshot_metrics.get("due_mints", 0),
                snapshot_metrics.get("passes_skipped", 0),
                snapshot_metrics.get("scheduled_migrations", 0),
                snapshot_metrics.get("scheduled_callout_watches", 0),
                snapshot_metrics.get("callout_watch_skipped_due_to_cap", 0),
                snapshot_metrics.get("scheduled_priority_candidates", 0),
                snapshot_metrics.get("scheduled_regular_candidates", 0),
                snapshot_metrics.get("skipped_migrations_capacity", 0),
                snapshot_metrics.get("skipped_priority_capacity", 0),
                snapshot_metrics.get("skipped_regular_capacity", 0),
                snapshot_metrics.get("dormant_below_market_cap", 0),
                snapshot_metrics.get("snapshots_pruned", 0),
            ),
        )

    run_write_transaction(
        connection, "persist_collection_heartbeat", persist_heartbeat,
        component="collector",
    )
    connection.commit()
    return (
        new_candidates, valid_profiles, overlap_count, request_count,
        discovery_status, error, http_429_count,
    )


def write_snapshot(
    connection, mint, ts, pairs, feature_settings=None, *,
    source_outcome=None, source_attempt_ts=None, source_http_status=None,
    source_error=None, source_details=None, market_provider="dexscreener",
    _profile=None,
):
    """Persist a market pair with one UTC time for ts and market_source_ts."""
    def persist_no_match():
        if source_outcome is None:
            connection.execute(
                "INSERT INTO snapshots (mint, ts, found) VALUES (?, ?, 0)",
                (mint, ts),
            )
            return None
        status = {
            "success_empty": "no_match",
            "request_failure": "failed",
            "invalid_response": "invalid_response",
            "partial_result": "partial",
        }.get(source_outcome, "unavailable")
        attempt_ts = source_attempt_ts or ts
        details = {
            "provider": market_provider,
            "outcome": source_outcome,
            "attempted_at": attempt_ts,
            "http_status": source_http_status,
            "error": _safe_error_details(source_error),
            "additional": source_details or {},
            "previous_successful_observation": _last_successful_market_observation(
                connection, mint
            ),
            "previous_observation_freshness": "not_refreshed_by_this_attempt",
        }
        cursor = connection.execute(
            """INSERT INTO snapshots
            (mint,ts,found,market_source,market_source_ts,market_data_status,
             market_coverage_json)
            VALUES (?,?,0,?,NULL,?,?)""",
            (
                mint, attempt_ts, market_provider, status,
                json.dumps(details, ensure_ascii=False, separators=(",", ":")),
            ),
        )
        return (cursor.lastrowid, None, None)

    if not pairs:
        return persist_no_match()
    observation_ts = source_attempt_ts or utc_now()
    if _valid_utc_timestamp(observation_ts) is None:
        raise RuntimeError(
            "Collector generated an invalid UTC market observation timestamp."
        )
    selection_started = time.monotonic()
    previous = connection.execute(
        """SELECT id, ts, dex_id, pair_address, liquidity_usd
        FROM snapshots WHERE mint = ? AND found = 1
        ORDER BY id DESC LIMIT 1""",
        (mint,),
    ).fetchone()
    lifecycle_table_exists = connection.execute(
        """SELECT 1 FROM sqlite_master
        WHERE type='table' AND name='token_lifecycle_observations'"""
    ).fetchone() is not None
    migration_destination = None
    migration_dex_id = None
    if lifecycle_table_exists:
        migration = connection.execute(
            """SELECT tlo.destination_pool
            FROM token_lifecycle_observations AS tlo
            WHERE tlo.mint=?
              AND tlo.source='pumpportal'
              AND tlo.launchpad='pump.fun'
              AND tlo.status='MIGRATED_CONFIRMED'
              AND tlo.migration_signature IS NOT NULL
              AND tlo.destination_pool IS NOT NULL
              AND json_valid(tlo.evidence_json)
              AND json_extract(
                  tlo.evidence_json,'$.pumpportal_migration_event'
              )=1
              AND datetime(tlo.observed_at)<=datetime(?)
            ORDER BY datetime(tlo.observed_at) DESC,tlo.snapshot_id DESC
            LIMIT 1""",
            (mint, observation_ts),
        ).fetchone()
        if migration is not None:
            destination = migration[0]
            if is_solana_public_key(destination):
                migration_destination = destination
            else:
                migration_dex_id = _migration_protocol_dex_id(destination)
    inbox_table_exists = connection.execute(
        """SELECT 1 FROM sqlite_master
        WHERE type='table' AND name='pumpportal_migration_event_inbox'"""
    ).fetchone() is not None
    if migration_destination is None and inbox_table_exists:
        pending_event = connection.execute(
            """SELECT pool FROM pumpportal_migration_event_inbox
            WHERE mint=? AND processing_status='pending' AND pool IS NOT NULL
              AND datetime(received_at)<=datetime(?)
            ORDER BY datetime(received_at) DESC,event_id DESC LIMIT 1""",
            (mint, observation_ts),
        ).fetchone()
        if pending_event is not None:
            destination = pending_event[0]
            if is_solana_public_key(destination):
                migration_destination = destination
            else:
                migration_dex_id = _migration_protocol_dex_id(destination)
    if _profile is not None:
        _profile["selection_ms"] = (
            time.monotonic() - selection_started
        ) * 1000
    valid_pairs = [
        pair for pair in pairs
        if build_pairing_context(mint, pair) is not None
    ]
    if not valid_pairs:
        return persist_no_match()

    def liquidity_rank(item):
        liquidity = item.get("liquidity")
        liquidity_usd = numeric_value(
            liquidity.get("usd") if isinstance(liquidity, dict) else None
        )
        return liquidity_usd if liquidity_usd is not None and liquidity_usd >= 0 else 0

    pair_selection_basis = "highest_liquidity_valid_pair"
    pair = None
    if isinstance(migration_destination, str):
        pair = next(
            (
                item for item in valid_pairs
                if item.get("pairAddress") == migration_destination
            ),
            None,
        )
        if pair is not None:
            pair_selection_basis = "verified_migration_destination"
    if pair is None and migration_dex_id:
        pair = next(
            (
                item for item in valid_pairs
                if str(item.get("dexId") or "").strip().casefold()
                == migration_dex_id
            ),
            None,
        )
        if pair is not None:
            pair_selection_basis = "verified_migration_destination_protocol"
    if pair is None and previous is not None:
        pair = next(
            (
                item for item in valid_pairs
                if item.get("pairAddress") == previous[3]
            ),
            None,
        )
        if pair is not None:
            pair_selection_basis = "previous_snapshot_pair"
    if pair is None:
        pair = max(valid_pairs, key=liquidity_rank)
    pairing = build_pairing_context(mint, pair)
    quote_side_candidate = pairing["target_token_side"] == "quote"
    metric_pair = pair
    if quote_side_candidate:
        # DexScreener pair price, price change and valuation fields are not
        # verified for the quote token. Pair activity/liquidity remain usable.
        metric_pair = dict(pair)
        metric_pair.update({
            "priceUsd": None,
            "marketCap": None,
            "fdv": None,
            "priceChange": None,
            "info": {},
        })
    raw_json = None
    raw_json = json.dumps(pair, ensure_ascii=False)
    txns = pair.get("txns")
    txns = txns if isinstance(txns, dict) else {}
    m5 = txns.get("m5")
    m5 = m5 if isinstance(m5, dict) else {}
    h24 = txns.get("h24")
    h24 = h24 if isinstance(h24, dict) else {}
    info = pair.get("info")
    info = info if isinstance(info, dict) and not quote_side_candidate else {}
    if _profile is None:
        market_values = pair_market_values(
            connection, mint, metric_pair, observation_ts,
            feature_settings or {},
        )
    else:
        market_values = pair_market_values(
            connection, mint, metric_pair, observation_ts,
            feature_settings or {}, _profile=_profile,
        )
    coverage = json.loads(market_values["market_coverage_json"])
    if source_outcome is not None:
        coverage["source_attempt"] = {
            "provider": market_provider,
            "outcome": source_outcome,
            "attempted_at": source_attempt_ts or observation_ts,
            "http_status": source_http_status,
            "error": _safe_error_details(source_error),
            "additional": source_details or {},
        }
    coverage["target_token_side"] = "quote" if quote_side_candidate else "base"
    coverage["pairing_context"] = pairing
    coverage["metric_scope"] = pairing["metric_scope"]
    coverage["pair_selection"] = {
        "basis": pair_selection_basis,
        "verified_migration_destination": migration_destination,
        "selected_pair_address": pair.get("pairAddress"),
        "selected_pair_matches_migration_destination": (
            pair.get("pairAddress") == migration_destination
            if migration_destination is not None else None
        ),
        "selected_pair_matches_previous_snapshot": (
            pair.get("pairAddress") == previous[3]
            if previous is not None else None
        ),
    }
    if quote_side_candidate:
        coverage["unsupported_token_specific_fields"] = [
            "price_usd", "price_change_*", "market_cap_usd", "fdv_usd",
            "token_social_metadata",
        ]
    market_values["market_coverage_json"] = json.dumps(
        coverage, ensure_ascii=False, separators=(",", ":")
    )
    liquidity = pair.get("liquidity")
    liquidity = liquidity if isinstance(liquidity, dict) else {}
    liquidity_usd = liquidity.get("usd")
    snapshot_values = {
        "mint": mint,
        "ts": observation_ts,
        "found": 1,
        "dex_id": pair.get("dexId"),
        "pair_address": pair.get("pairAddress"),
        "target_token_mint": pairing["target_token_mint"],
        "base_token_mint": pairing["base_token_mint"],
        "base_token_symbol": pairing["base_token_symbol"],
        "quote_token_mint": pairing["quote_token_mint"],
        "quote_token_symbol": pairing["quote_token_symbol"],
        "quote_asset": pairing["quote_asset"],
        "target_token_side": pairing["target_token_side"],
        "pairing_status": pairing["pairing_status"],
        "mcap": parse_mcap(metric_pair),
        "liquidity_usd": liquidity_usd,
        "price_usd": parse_price_usd(metric_pair),
        "buys_m5": m5.get("buys"),
        "sells_m5": m5.get("sells"),
        "buys_h24": h24.get("buys"),
        "sells_h24": h24.get("sells"),
        # Social metadata is sourced from the exact-mint Solana Tracker
        # token profile. Keep this legacy column NULL for new snapshots.
        "has_social": None,
        "pair_created_at_ms": pair.get("pairCreatedAt"),
        "raw_json": raw_json,
        **market_values,
    }
    columns = ", ".join(snapshot_values)
    placeholders = ", ".join("?" for _ in snapshot_values)
    insert_started = time.monotonic()
    cursor = connection.execute(
        f"INSERT INTO snapshots ({columns}) VALUES ({placeholders})",
        tuple(snapshot_values.values()),
    )
    if _profile is not None:
        _profile["snapshot_insert_ms"] = (
            time.monotonic() - insert_started
        ) * 1000
    pair_address = pair.get("pairAddress")
    if isinstance(pair_address, str) and pair_address:
        pools_table_exists = connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='pools'"
        ).fetchone()
        if pools_table_exists:
            connection.execute(
                """INSERT OR IGNORE INTO pools
                (pool_address,mint,first_seen_at) VALUES (?,?,?)""",
                (pair_address, mint, observation_ts),
            )
    return cursor.lastrowid, pair_address, liquidity_usd is not None


def run_forever(stop_event=None):
    owns_signal_handlers = stop_event is None
    stop_event = stop_event or Event()
    handled_signals = [signal.SIGINT]
    if hasattr(signal, "SIGBREAK"):
        handled_signals.append(signal.SIGBREAK)

    def request_shutdown(_signum, _frame):
        stop_event.set()

    previous_handlers = {}
    if owns_signal_handlers:
        previous_handlers = {
            signum: signal.getsignal(signum) for signum in handled_signals
        }
        for signum in handled_signals:
            signal.signal(signum, request_shutdown)
    global _COLLECTOR_STOP_EVENT
    _COLLECTOR_STOP_EVENT = stop_event
    try:
        _run_forever(stop_event)
    finally:
        stop_event.set()
        if owns_signal_handlers:
            for signum, handler in previous_handlers.items():
                signal.signal(signum, handler)
        _COLLECTOR_STOP_EVENT = None


def load_market_feature_config():
    with (ROOT / "config" / "collection.json").open(
        encoding="utf-8"
    ) as config_file:
        collection_config = json.load(config_file)
    market_features = collection_config.get("market_features")
    if not isinstance(market_features, dict):
        raise ValueError(
            "collection.json must contain a market_features object."
        )
    return market_features


def load_market_data_provider():
    with (ROOT / "config" / "collection.json").open(
        encoding="utf-8"
    ) as config_file:
        collection_config = json.load(config_file)
    provider = collection_config.get("market_data_provider", "solana_tracker")
    if provider != "solana_tracker":
        raise ValueError(
            "collection.json market_data_provider must be 'solana_tracker'; "
            "DexScreener is not enabled for active market collection."
        )
    return provider


def load_kol_wallet_tracker_enabled():
    with (ROOT / "config" / "collection.json").open(
        encoding="utf-8"
    ) as config_file:
        collection_config = json.load(config_file)
    tracker_config = collection_config.get("kol_wallet_tracker")
    if (
        not isinstance(tracker_config, dict)
        or not isinstance(tracker_config.get("enabled"), bool)
    ):
        raise ValueError(
            "collection.json must contain a kol_wallet_tracker.enabled boolean."
        )
    return tracker_config["enabled"]


def _run_forever(stop_event):
    connection = None
    snapshot_worker = None
    pumpportal_worker = None
    solana_tracker_worker = None
    solana_tracker_rpc_worker = None
    mint_authority_worker = None
    kol_wallet_tracker_worker = None
    try:
        market_features = load_market_feature_config()
        market_data_provider = load_market_data_provider()
        kol_wallet_tracker_enabled = load_kol_wallet_tracker_enabled()
        tracker_keys = configured_solana_tracker_api_keys()
        if market_data_provider == "solana_tracker" and not tracker_keys:
            raise RuntimeError(
                "Solana Tracker is selected for market data, but no active "
                "API keys are configured; refusing to silently use DexScreener."
            )
        if stop_event.is_set():
            return
        connection = connect()
        connection.execute(
            f"PRAGMA busy_timeout = {SQLITE_RUNTIME_BUSY_TIMEOUT_MS}"
        )
        snapshot_worker = SnapshotWorker(
            market_features,
            enabled=False,
        )
        if kol_wallet_tracker_enabled:
            kol_wallet_tracker_worker = KolWalletTrackerWorker(
                db_path=DB_PATH,
                stop_event=stop_event,
            )
            kol_wallet_tracker_worker.start()
        pumpportal_worker = PumpPortalMigrationWorker(
            stop_event=stop_event,
            on_migration_persisted=snapshot_worker.wake_for_new_token,
        )
        solana_tracker_rpc_worker = SolanaTrackerRpcMigrationWorker(
            db_path=DB_PATH,
            stop_event=stop_event,
            event_writer=pumpportal_worker,
        )
        pumpportal_worker.on_disconnect = (
            solana_tracker_rpc_worker.request_peer_gap_backfill
        )
        pumpportal_worker.on_reconnected = (
            solana_tracker_rpc_worker.request_peer_gap_backfill
        )
        pumpportal_worker.start()
        solana_tracker_rpc_worker.start()
        mint_authority_worker = MintAuthorityWorker(
            db_path=DB_PATH, stop_event=stop_event
        )
        mint_authority_worker.start()
        if tracker_keys:
            solana_tracker_worker = SolanaTrackerCollectionWorker(
                db_path=DB_PATH,
                stop_event=stop_event,
            )
            solana_tracker_worker.start()
        else:
            _safe_print(
                "Solana Tracker HTTP collection is not configured; "
                "set SOLANA_TRACKER_API_KEY or any numbered SOLANA_TRACKER_API_KEY_N slot to enable it.",
                flush=True,
            )
        # Solana Tracker RPC independently detects confirmed Pump.fun migrations.
        kol_wallet_status = (
            "enabled" if kol_wallet_tracker_worker is not None
            else "disabled (config)"
        )
        pumpportal_status = (
            "enabled" if pumpportal_worker.enabled
            else "disabled (API key missing)"
        )
        rpc_migration_status = (
            "enabled" if solana_tracker_rpc_worker.enabled
            else "disabled (RPC API key missing)"
        )
        _safe_print(
            f"Solana Tracker KOL wallet streaming is {kol_wallet_status}; "
            f"PumpPortal migration intake is {pumpportal_status}; "
            f"Solana Tracker RPC migration intake is {rpc_migration_status}.",
            flush=True,
        )
    except BaseException:
        stop_event.set()
        for worker in (
            kol_wallet_tracker_worker,
            solana_tracker_rpc_worker,
            solana_tracker_worker,
            mint_authority_worker,
            snapshot_worker,
            pumpportal_worker,
        ):
            if worker is not None:
                try:
                    worker.close()
                except Exception:
                    log_cycle_exception()
        if connection is not None:
            connection.close()
        raise

    profile_last_call = [None]
    tick = 0
    try:
        if pumpportal_worker.enabled:
            _safe_print(
                "Waiting for PumpPortal migration subscriptions to be accepted.",
                flush=True,
            )
            if not pumpportal_worker.wait_until_connected():
                return
        if (
            solana_tracker_rpc_worker.enabled
            and not solana_tracker_rpc_worker.wait_until_connected(timeout=15)
            and not stop_event.is_set()
        ):
            _safe_print(
                "Solana Tracker RPC migration subscription is not connected; "
                "automatic reconnect is active.",
                flush=True,
            )
        _safe_print("Collector ready.", flush=True)
        _safe_print(
            "Market data provider=solana_tracker; "
            "DexScreener snapshot polling is disabled.",
            flush=True,
        )
        with httpx.Client(timeout=20.0, follow_redirects=True) as client:
            while not stop_event.is_set():
                started = time.monotonic()
                tick += 1
                try:
                    snapshot_metrics, new_pool_snapshots = snapshot_worker.poll()
                    result = run_cycle(
                        connection,
                        client,
                        profile_last_call=profile_last_call,
                        snapshot_metrics=snapshot_metrics,
                        new_pool_snapshots=new_pool_snapshots,
                        pumpportal_worker=pumpportal_worker,
                        solana_tracker_worker=solana_tracker_worker,
                    )
                    if result is None:
                        raise RuntimeError("Collector cycle returned no result.")
                    (
                        new_count, profile_returned, profile_overlap,
                        profile_requests, profile_status, profile_error,
                        profile_429_count,
                    ) = result
                    if profile_status not in {"completed", "not_due"}:
                        _safe_print(
                            "Solana Tracker latest-token discovery "
                            f"{profile_status}: {_safe_error_details(profile_error)}",
                            flush=True,
                        )
                    pass_seconds = snapshot_metrics["snapshot_pass_seconds"]
                    pass_seconds_display = (
                        f"{pass_seconds:.2f}s" if pass_seconds is not None else "n/a"
                    )
                    _safe_print(
                        f"new_candidates={new_count}, "
                        f"solana_tracker_discovery_returned={profile_returned}, "
                        f"solana_tracker_discovery_seen={profile_overlap}, "
                        f"solana_tracker_discovery_status={profile_status}, "
                        f"last_pass_snapshots_written="
                        f"{snapshot_worker.last_snapshots_written}, "
                        f"DexScreener requests={snapshot_metrics['dex_requests']}, "
                        f"DexScreener empty batches={snapshot_metrics['dex_empty_batches']}, "
                        f"DexScreener 429s={snapshot_metrics['dex_429_count']}, "
                        f"DexScreener errors={snapshot_metrics['dex_error_count']}, "
                        f"Solana Tracker discovery requests/cycle={profile_requests}, "
                        f"solana_tracker_discovery_429_count={profile_429_count}, "
                        f"http_429_count="
                        f"{profile_429_count + snapshot_metrics['dex_429_count']}, "
                        f"snapshot_pass_seconds={pass_seconds_display}, "
                        f"snapshot_pass_status={snapshot_metrics['snapshot_pass_status']}, "
                        f"snapshot_pass_running={snapshot_metrics['snapshot_pass_running']}, "
                        f"snapshot_pass_reason={snapshot_metrics['snapshot_pass_reason']}, "
                        f"snapshot_pass_started_at="
                        f"{snapshot_metrics['snapshot_pass_started_at']}, "
                        f"snapshot_pass_completed_at="
                        f"{snapshot_metrics['snapshot_pass_completed_at']}, "
                        f"snapshot_candidates={snapshot_metrics['candidate_count']}, "
                        f"due_mints={snapshot_metrics['due_mints']}, "
                        f"scheduled_mints={snapshot_metrics['scheduled_mints']}, "
                        f"skipped_not_due={snapshot_metrics['skipped_not_due']}, "
                        f"skipped_capacity={snapshot_metrics['skipped_capacity']}, "
                        f"deferred_mints={snapshot_metrics['deferred_mints']}, "
                        f"provider_attempted_mints="
                        f"{snapshot_metrics['provider_attempted_mints']}, "
                        f"provider_fetched_mints="
                        f"{snapshot_metrics['provider_fetched_mints']}, "
                        f"provider_failed_mints="
                        f"{snapshot_metrics['provider_failed_mints']}, "
                        f"persistence_failures="
                        f"{snapshot_metrics['persistence_failures']}, "
                        f"persistence_retry_attempts="
                        f"{snapshot_metrics['persistence_retry_attempts']}, "
                        f"data_snapshots_persisted="
                        f"{snapshot_metrics['data_snapshots_persisted']}, "
                        f"skip_reasons_json="
                        f"{json.dumps(snapshot_metrics['skip_reasons'], sort_keys=True)}, "
                        f"callout_watch_mints={snapshot_metrics['callout_watch_mints']}, "
                        f"callout_watch_due={snapshot_metrics['callout_watch_due']}, "
                        f"callout_watch_skipped_due_to_cap="
                        f"{snapshot_metrics['callout_watch_skipped_due_to_cap']}, "
                        f"callout_watch_requested="
                        f"{snapshot_metrics.get('callout_watch_requested', 0)}, "
                        f"callout_watch_observed="
                        f"{snapshot_metrics.get('callout_watch_observed', 0)}, "
                        f"callout_watch_failed="
                        f"{snapshot_metrics.get('callout_watch_failed', 0)}, "
                        f"passes_skipped={snapshot_metrics['passes_skipped']}, "
                        f"passes_skipped_delta="
                        f"{snapshot_metrics['passes_skipped_delta']}, "
                        f"snapshot_stage_seconds="
                        f"{json.dumps(snapshot_metrics.get('stage_seconds', {}), sort_keys=True)}",
                        flush=True,
                    )
                    remaining = (
                        COLLECTOR_POLL_INTERVAL_SECONDS
                        - (time.monotonic() - started)
                    )
                    deadline = time.monotonic() + max(0, remaining)
                    while not stop_event.is_set():
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            break
                        if snapshot_worker.wake_event.wait(
                            min(1.0, remaining)
                        ):
                            snapshot_worker.wake_event.clear()
                            break
                except Exception:
                    if stop_event.is_set():
                        break
                    try:
                        connection.rollback()
                    except sqlite3.Error:
                        pass
                    log_cycle_exception()
                    stop_event.wait(5)
    finally:
        stop_event.set()
        clean_shutdown = True
        for worker in (
            kol_wallet_tracker_worker,
            solana_tracker_rpc_worker,
            solana_tracker_worker,
            mint_authority_worker,
            snapshot_worker,
            pumpportal_worker,
        ):
            if worker is None:
                continue
            try:
                if not worker.close():
                    clean_shutdown = False
                    _safe_print(
                        f"Collector worker did not stop cleanly: "
                        f"{type(worker).__name__}",
                        flush=True,
                    )
            except Exception:
                clean_shutdown = False
                log_cycle_exception()
        if connection is not None:
            connection.close()
        if clean_shutdown:
            _safe_print("Collector stopped cleanly.", flush=True)
