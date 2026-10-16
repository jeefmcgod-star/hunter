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
    connect,
    is_sqlite_lock_error,
    run_write_transaction,
)
from app.pumpportal import PumpPortalMigrationWorker, parse_migration_event
from app.mint_authority import MintAuthorityWorker
from app.metrics import derive_market_metrics
from app.pairing import build_pairing_context
from app.providers.solana_tracker import configured_solana_tracker_api_keys
from app.solana_tracker_collection import SolanaTrackerCollectionWorker
from app.kol_wallet_tracker import KolWalletTrackerWorker
from app.sources import (
    DEX_BATCH_URL,
    dexscreener_lookup,
)


ERROR_LOG_PATH = Path(__file__).resolve().parents[1] / "logs" / "collector_errors.log"
ROOT = Path(__file__).resolve().parents[1]
LOGGER = logging.getLogger(__name__)
_COLLECTOR_STOP_EVENT = None
CALL_OUTCOME_OBSERVATION_INTERVAL_SECONDS = 300
CALL_OUTCOME_OBSERVATION_RETRY_BASE_SECONDS = 30
CALL_OUTCOME_OBSERVATION_RETRY_MAX_SECONDS = 300
CALL_OUTCOME_MAX_OBSERVATION_GAP_MINUTES = 10
ORDINARY_MINT_RESERVE_PER_PASS = 300


def _safe_print(*args, **kwargs):
    try:
        print(*args, **kwargs)
    except OSError:
        if _COLLECTOR_STOP_EVENT is not None:
            _COLLECTOR_STOP_EVENT.set()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def log_cycle_exception(context=None):
    header = utc_now()
    if context:
        header = f"{header} {context}"
    message = f"{header}\n{traceback.format_exc()}\n"
    try:
        ERROR_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        with ERROR_LOG_PATH.open("a", encoding="utf-8") as error_log:
            error_log.write(message)
    except OSError as log_error:
        try:
            sys.stderr.write(
                f"Could not write collector error log: {log_error}\n{message}"
            )
        except OSError:
            pass


def parse_mcap(pair):
    return numeric_value(pair.get("marketCap"))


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
    text = str(value or "").replace("\r", " ").replace("\n", " ")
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
    return min(60 * (2 ** min(max(int(attempts) - 1, 0), 5)), 1800)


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


def _callout_observation_watch_mints(connection, now):
    tables = {
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    if "automatic_callouts" not in tables:
        return {}

    watched = {}
    rows = connection.execute(
        """SELECT snapshot_id,mint,callout_ts,outcome_config_json
        FROM automatic_callouts
        WHERE outcome_status='pending' AND mint IS NOT NULL"""
    )
    for row in rows:
        try:
            decision = _valid_utc_timestamp(row["callout_ts"])
            outcome_config = json.loads(row["outcome_config_json"])
        except (AttributeError, TypeError, ValueError, json.JSONDecodeError):
            continue
        if (
            decision is None
            or not isinstance(outcome_config, dict)
        ):
            continue
        horizon_minutes = outcome_config.get("window_minutes")
        if (
            not isinstance(horizon_minutes, (int, float))
            or isinstance(horizon_minutes, bool)
            or horizon_minutes <= 0
            or decision + timedelta(minutes=horizon_minutes) <= now
        ):
            continue
        record = {
            "snapshot_id": row["snapshot_id"],
            "decision_ts": row["callout_ts"],
            "horizon_minutes": horizon_minutes,
        }
        watched.setdefault(row["mint"], []).append(record)
    return watched


def _ensure_watch_state(connection, mint, decision_ts, now):
    connection.execute(
        """INSERT INTO callout_observation_watch_state
        (mint,decision_ts,last_requested_at,coverage_status,updated_at)
        VALUES (?,?,?,'tracking',?)
        ON CONFLICT(mint) DO UPDATE SET
            decision_ts=CASE
                WHEN callout_observation_watch_state.decision_ts IS NULL
                  OR datetime(excluded.decision_ts)
                     < datetime(callout_observation_watch_state.decision_ts)
                THEN excluded.decision_ts
                ELSE callout_observation_watch_state.decision_ts
            END,
            updated_at=excluded.updated_at""",
        # Empty means the watch row exists but no request has been attempted.
        (mint, decision_ts, "", now.isoformat()),
    )


def _mark_watch_request(connection, mints, requested_at, settings):
    connection.executemany(
        """UPDATE callout_observation_watch_state
        SET last_requested_at=?,next_attempt_at=?,updated_at=?
        WHERE mint=?""",
        [
            (
                requested_at.isoformat(),
                (
                    requested_at
                    + timedelta(
                        seconds=settings["observation_retry_base_seconds"]
                    )
                ).isoformat(),
                requested_at.isoformat(),
                mint,
            )
            for mint in mints
        ],
    )
    connection.commit()


def _mark_watch_failure(
    connection, mints, failed_at, error, settings, commit=True
):
    for mint in mints:
        row = connection.execute(
            """SELECT consecutive_failures FROM callout_observation_watch_state
            WHERE mint=?""",
            (mint,),
        ).fetchone()
        failures = (row[0] if row else 0) + 1
        delay = min(
            settings["observation_retry_base_seconds"] * (2 ** min(failures - 1, 5)),
            settings["observation_retry_max_seconds"],
        )
        connection.execute(
            """UPDATE callout_observation_watch_state
            SET consecutive_failures=?,last_error=?,next_attempt_at=?,
                updated_at=? WHERE mint=?""",
            (
                failures,
                str(error)[:500],
                (failed_at + timedelta(seconds=delay)).isoformat(),
                failed_at.isoformat(),
                mint,
            ),
        )
    if commit:
        connection.commit()


def _mark_watch_success(connection, mint, observation_ts):
    connection.execute(
        """UPDATE callout_observation_watch_state
        SET last_successful_observation_ts=?,next_attempt_at=NULL,
            consecutive_failures=0,last_error=NULL,updated_at=?
        WHERE mint=?""",
        (observation_ts, observation_ts, mint),
    )


def _persist_mint_snapshot(
    connection, mint, cycle_ts, pairs, feature_settings, watched,
    watch_settings, source_observation=None,
):
    source_observation = source_observation or {}
    snapshot = write_snapshot(
        connection, mint, cycle_ts, pairs, feature_settings,
        source_outcome=source_observation.get("outcome"),
        source_attempt_ts=source_observation.get("attempted_at"),
        source_http_status=source_observation.get("http_status"),
        source_error=source_observation.get("error"),
        source_details=source_observation.get("details"),
    )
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
        _mark_watch_success(connection, mint, row["market_source_ts"])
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
    max_attempts = 3
    for attempt in range(1, max_attempts + 1):
        try:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute("SAVEPOINT snapshot_mint")
            result = persist()
            connection.execute("RELEASE SAVEPOINT snapshot_mint")
            connection.commit()
            return result, attempt - 1
        except sqlite3.OperationalError as error:
            connection.rollback()
            if not is_sqlite_lock_error(error):
                raise
            error.hunter_snapshot_retry_attempts = attempt - 1
            if attempt == max_attempts:
                LOGGER.error(
                    "sqlite_write_failed component=collector "
                    "operation=persist_snapshot pid=%s mint=%s error=%s "
                    "retry_count=%s/%s",
                    os.getpid(), mint, error,
                    attempt - 1, max_attempts - 1,
                )
                raise
            log_cycle_exception(
                "sqlite_write_retry component=collector "
                "operation=persist_snapshot "
                f"pid={os.getpid()} "
                f"pass_started_at={pass_started_at} mint={mint} "
                f"error={error} retry_count={attempt}/{max_attempts - 1}"
            )
            time.sleep(0.05 * (2 ** (attempt - 1)))
        except Exception:
            connection.rollback()
            raise
    raise RuntimeError("Snapshot persistence retry loop ended unexpectedly.")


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
            connection.execute(
                """UPDATE callout_observation_watch_state
                SET coverage_status='gap_exceeded',coverage_reason=?,updated_at=?
                WHERE mint=? AND coverage_status!='gap_exceeded'""",
                (
                    json.dumps(breached, separators=(",", ":")),
                    now.isoformat(),
                    mint,
                ),
            )
        if latest_observation is not None:
            _mark_watch_success(
                connection, mint, latest_observation.isoformat()
            )
    connection.commit()


def pair_market_values(connection, mint, pair, ts, feature_settings):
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
        "volume_h6_usd": numeric_value(volume.get("h6")),
        "volume_h24_usd": numeric_value(volume.get("h24")),
        "price_change_m5_pct": numeric_value(price_change.get("m5")),
        "price_change_h1_pct": numeric_value(price_change.get("h1")),
        "price_change_h6_pct": numeric_value(price_change.get("h6")),
        "price_change_h24_pct": numeric_value(price_change.get("h24")),
        "buys_h1": integer_value((txns.get("h1") or {}).get("buys"))
        if isinstance(txns.get("h1"), dict) else None,
        "sells_h1": integer_value((txns.get("h1") or {}).get("sells"))
        if isinstance(txns.get("h1"), dict) else None,
        "buys_h6": integer_value((txns.get("h6") or {}).get("buys"))
        if isinstance(txns.get("h6"), dict) else None,
        "sells_h6": integer_value((txns.get("h6") or {}).get("sells"))
        if isinstance(txns.get("h6"), dict) else None,
        "txns_m5": None,
        "txns_h1": None,
        "txns_h6": None,
        "txns_h24": None,
        "liquidity_to_market_cap": None,
        "liquidity_change_m5_pct": None,
        "liquidity_change_h1_pct": None,
        "liquidity_change_h6_pct": None,
        "liquidity_change_h24_pct": None,
        "pool_age_minutes": None,
        "token_age_minutes": None,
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
        "market_source": "dexscreener",
        "market_source_ts": ts,
        "market_data_status": None,
        "market_coverage_json": None,
    }
    for period, target in (
        ("m5", "txns_m5"),
        ("h1", "txns_h1"),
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
    if isinstance(pair_address, str) and pair_address:
        history = connection.execute(
            """SELECT ts, price_usd, liquidity_usd, volume_h1_usd
            FROM snapshots
            WHERE mint = ? AND pair_address = ? AND found = 1
            ORDER BY ts DESC, id DESC
            LIMIT 1500""",
            (mint, pair_address),
        ).fetchall()
    history.reverse()
    derived = derive_market_metrics(
        {
            "ts": ts,
            "price_usd": numeric_value(pair.get("priceUsd")),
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
    values.update(derived)
    required_values = (
        numeric_value(pair.get("priceUsd")),
        numeric_value(liquidity.get("usd")),
        values["market_cap_usd"],
    )
    values["market_data_status"] = (
        "complete" if all(
            value is not None and value > 0 for value in required_values
        )
        else "partial"
    )
    provider_coverage = {
        "price_usd": numeric_value(pair.get("priceUsd")),
        "liquidity_usd": numeric_value(liquidity.get("usd")),
        "legacy_mcap": numeric_value(parse_mcap(pair)),
        "market_cap_usd": values["market_cap_usd"],
        "fdv_usd": values["fdv_usd"],
        "token_age_minutes": values["token_age_minutes"],
        "pair_created_at_ms": pair_created_at_ms,
    }
    provider_fields = (
        "volume_m5_usd",
        "volume_h1_usd",
        "volume_h6_usd",
        "volume_h24_usd",
        "price_change_m5_pct",
        "price_change_h1_pct",
        "price_change_h6_pct",
        "price_change_h24_pct",
        "buys_h1",
        "sells_h1",
        "buys_h6",
        "sells_h6",
        "txns_m5",
        "txns_h1",
        "txns_h6",
        "txns_h24",
    )
    provider_coverage.update(
        {name: values[name] for name in provider_fields}
    )
    present_fields = [
        name for name, value in provider_coverage.items() if value is not None
    ]
    values["market_coverage_json"] = json.dumps(
        {
            "provider": "dexscreener",
            "present_fields": present_fields,
            "missing_fields": [
                name for name, value in provider_coverage.items()
                if value is None
            ],
            "unsupported_fields": [],
            "derived_fields_present": [
                name for name in (
                    "pool_age_minutes",
                    "liquidity_to_market_cap",
                    "liquidity_change_m5_pct",
                    "liquidity_change_h1_pct",
                    "liquidity_change_h6_pct",
                    "liquidity_change_h24_pct",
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
    new_pool_snapshots = []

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
            "new_pool_snapshots": new_pool_snapshots,
            "snapshot_pass_seconds": finished_at - started,
            "finished_at": finished_at,
        }

    try:
        connection = sqlite3.connect(db_path, timeout=60)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout = 60000")
        connection.execute("PRAGMA journal_mode=WAL")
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
                       OR datetime(next_discovery_at)<=datetime(?))""",
                (now.isoformat(),),
            )
        }
        candidates = connection.execute(
            "SELECT mint, last_pool_seen_at FROM candidates"
        ).fetchall()
        candidate_count = len(candidates)
        excluded_mints = {
            row[0] for row in connection.execute(
                "SELECT mint FROM candidate_tracking_exclusions"
            )
        }
        candidates.sort(
            key=lambda candidate: candidate[1] or "",
            reverse=True,
        )
        watched_mints = _callout_observation_watch_mints(connection, now)
        callout_watch_mints = len(watched_mints)
        for mint, records in watched_mints.items():
            _ensure_watch_state(
                connection,
                mint,
                min(records, key=lambda record: record["decision_ts"])[
                    "decision_ts"
                ],
                now,
            )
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
        due_migration_mints = []
        for mint, last_pool_seen_at in candidates:
            if stop_event.is_set():
                break
            watched = mint in watched_mints
            if mint in pending_migration_mints:
                if mint in migration_due_mints:
                    due_migration_mints.append(mint)
                continue
            if mint in excluded_mints and not watched:
                skipped_excluded += 1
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
            else:
                if last_pool_seen_at is None:
                    continue
                pool_seen_at = datetime.fromisoformat(last_pool_seen_at)
                age = (now - pool_seen_at).total_seconds()
                if 0 <= age < 30 * 60:
                    interval = 60
                elif 30 * 60 <= age < 6 * 60 * 60:
                    interval = 5 * 60
                else:
                    continue
            latest = connection.execute(
                "SELECT ts FROM snapshots WHERE mint = ? ORDER BY ts DESC LIMIT 1",
                (mint,),
            ).fetchone()
            latest_is_due = latest is None or (
                now - datetime.fromisoformat(latest[0])
            ).total_seconds() >= interval
            if latest_is_due:
                regular_due.append(mint)

        watched_due.sort(key=lambda item: (item[0], item[1], item[2]))
        callout_watch_due = len(watched_due)
        maximum_per_pass = 1500
        due_count = len(watched_due) + len(regular_due) + len(due_migration_mints)
        migration_due_mints = set(due_migration_mints)
        selected_watched_due, selected_regular_due = _select_due_mints(
            watched_due,
            regular_due,
            max(0, maximum_per_pass - len(migration_due_mints)),
            watch_settings["ordinary_mint_reserve_per_pass"],
        )
        callout_watch_selected = len(selected_watched_due)
        callout_watch_skipped_due_to_cap = max(
            0, callout_watch_due - callout_watch_selected
        )
        due = (
            selected_watched_due
            + sorted(migration_due_mints)
            + selected_regular_due
        )
        due = due[:maximum_per_pass]
        scheduled_mints = len(due)
        skipped_not_due = max(
            0, candidate_count - due_count - skipped_excluded
        )
        skipped_capacity = max(0, due_count - scheduled_mints)
        if time.monotonic() < dex_pause_state["paused_until"]:
            deferred_mints = scheduled_mints
            return make_result("deferred", "dexscreener_cooldown")

        cycle_ts = utc_now()
        with httpx.Client(timeout=20.0, follow_redirects=True) as client:
            for offset in range(0, len(due), 30):
                if stop_event.is_set():
                    break
                batch = due[offset:offset + 30]
                requested_watch_mints = [
                    mint for mint in batch if mint in watched_mints
                ]
                provider_attempted_mints += len(batch)
                dex_requests += 1
                if requested_watch_mints:
                    requested_at = datetime.now(timezone.utc)
                    _mark_watch_request(
                        connection,
                        requested_watch_mints,
                        requested_at,
                        watch_settings,
                    )
                    callout_watch_requested += len(requested_watch_mints)
                try:
                    lookup_result = dexscreener_lookup(
                        client, batch, dex_last_call
                    )
                except Exception as provider_exception:
                    provider_failed_mints += len(batch)
                    retry_at = utc_now()
                    for mint in batch:
                        if mint in migration_due_mints:
                            _mark_migration_discovery_attempt(
                                connection, mint, retry_at,
                                "request_failure", provider_exception,
                            )
                    connection.commit()
                    raise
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
                        if mint in migration_due_mints:
                            _mark_migration_discovery_attempt(
                                connection, mint, attempted_at, outcome, error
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
                    empty_batch_log = (
                        f"{cycle_ts} EMPTY BATCH: DexScreener returned zero pairs "
                        f"for {len(batch)} mints.\n"
                    )
                    try:
                        ERROR_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
                        with ERROR_LOG_PATH.open("a", encoding="utf-8") as error_log:
                            error_log.write(empty_batch_log)
                    except OSError as log_error:
                        _safe_print(
                            f"Could not write collector error log: {log_error}",
                            flush=True,
                        )
                    _safe_print("DEXSCREENER EMPTY BATCH", flush=True)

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
                    try:
                        mint_pairs = pairs_by_mint.get(mint, [])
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
                    if snapshot is not None:
                        new_pool_snapshots.append(
                            (snapshot[0], mint, snapshot[1])
                        )
                        snapshots_written += 1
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
                        connection.commit()
                if empty_batch and len(batch) >= 5:
                    dex_pause_state["paused_until"] = time.monotonic() + 120

        deferred_mints = max(
            0, scheduled_mints - provider_attempted_mints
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
    def __init__(self, feature_settings=None):
        self.executor = ThreadPoolExecutor(max_workers=1)
        self.stop_event = Event()
        self.dex_last_call = [None]
        self.dex_pause_state = {"paused_until": 0.0}
        self.future = None
        self.next_pass_at = time.monotonic()
        self.passes_skipped = 0
        self.last_pass_seconds = None
        self.last_due_mints = 0
        self.last_snapshots_written = None
        self.last_metrics = {
            "dex_requests": 0,
            "dex_empty_batches": 0,
            "dex_429_count": 0,
            "dex_error_count": 0,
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
            "callout_watch_mints": 0,
            "callout_watch_due": 0,
            "callout_watch_skipped_due_to_cap": 0,
            "callout_watch_requested": 0,
            "callout_watch_observed": 0,
            "callout_watch_failed": 0,
        }
        self.new_pool_snapshots = []
        self.feature_settings = feature_settings or {}

    def poll(self):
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
    discovery = (
        solana_tracker_worker.discover_if_due()
        if solana_tracker_worker is not None
        else {
            "status": "disabled",
            "requests": 0,
            "records_returned": 0,
            "candidates_added": 0,
            "candidates_seen": 0,
            "malformed_records": 0,
            "error": None,
        }
    )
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
             snapshot_pass_seconds, due_mints, passes_skipped)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                cycle_ts, valid_profiles, new_candidates, overlap_count,
                discovery_status, request_count, http_429_count,
                http_429_count, snapshot_metrics.get("dex_empty_batches", 0),
                snapshot_metrics.get("dex_429_count", 0),
                snapshot_metrics.get("dex_error_count", 0),
                snapshot_metrics.get("snapshot_pass_seconds"),
                snapshot_metrics.get("due_mints", 0),
                snapshot_metrics.get("passes_skipped", 0),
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
    source_error=None, source_details=None,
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
            "provider": "dexscreener",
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
            VALUES (?,?,0,'dexscreener',NULL,?,?)""",
            (
                mint, attempt_ts, status,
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
    if lifecycle_table_exists:
        migration = connection.execute(
            """SELECT tlo.destination_pool
            FROM token_lifecycle_observations AS tlo
            WHERE tlo.mint=? AND tlo.source='pumpportal'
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
            migration_destination = migration[0]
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
    market_values = pair_market_values(
        connection, mint, metric_pair, observation_ts, feature_settings or {}
    )
    coverage = json.loads(market_values["market_coverage_json"])
    if source_outcome is not None:
        coverage["source_attempt"] = {
            "provider": "dexscreener",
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
        "price_usd": metric_pair.get("priceUsd"),
        "buys_m5": m5.get("buys"),
        "sells_m5": m5.get("sells"),
        "buys_h24": h24.get("buys"),
        "sells_h24": h24.get("sells"),
        "has_social": (None if quote_side_candidate else
                        int(bool(info.get("socials") or info.get("websites")))),
        "pair_created_at_ms": pair.get("pairCreatedAt"),
        "raw_json": raw_json,
        **market_values,
    }
    columns = ", ".join(snapshot_values)
    placeholders = ", ".join("?" for _ in snapshot_values)
    cursor = connection.execute(
        f"INSERT INTO snapshots ({columns}) VALUES ({placeholders})",
        tuple(snapshot_values.values()),
    )
    pair_address = pair.get("pairAddress")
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


def _run_forever(stop_event):
    connection = None
    snapshot_worker = None
    pumpportal_worker = None
    solana_tracker_worker = None
    kol_wallet_worker = None
    mint_authority_worker = None
    try:
        market_features = load_market_feature_config()
        if stop_event.is_set():
            return
        connection = connect()
        connection.execute("PRAGMA busy_timeout = 60000")
        snapshot_worker = SnapshotWorker(market_features)
        pumpportal_worker = PumpPortalMigrationWorker(stop_event=stop_event)
        pumpportal_worker.start()
        mint_authority_worker = MintAuthorityWorker(
            db_path=DB_PATH, stop_event=stop_event
        )
        mint_authority_worker.start()
        tracker_keys = configured_solana_tracker_api_keys()
        if tracker_keys:
            solana_tracker_worker = SolanaTrackerCollectionWorker(
                db_path=DB_PATH,
                stop_event=stop_event,
            )
            solana_tracker_worker.start()
        else:
            _safe_print(
                "Solana Tracker HTTP collection is not configured; "
                "set SOLANA_TRACKER_API_KEY to enable it.",
                flush=True,
            )
        if (
            tracker_keys
            or os.getenv("SOLANA_TRACKER_DATASTREAM_API_KEY", "").strip()
            or os.getenv("SOLANA_TRACKER_WS_URL", "").strip()
            or os.getenv("SOLANA_TRACKER_DATASTREAM_URL", "").strip()
        ):
            kol_wallet_worker = KolWalletTrackerWorker(
                db_path=DB_PATH, stop_event=stop_event
            )
            kol_wallet_worker.start()
        else:
            _safe_print(
                "Solana Tracker KOL wallet streaming is not configured; "
                "set SOLANA_TRACKER_WS_URL from the dashboard, or configure "
                "SOLANA_TRACKER_DATASTREAM_API_KEY.",
                flush=True,
            )
    except BaseException:
        stop_event.set()
        for worker in (
            solana_tracker_worker,
            kol_wallet_worker,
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
        _safe_print("Collector ready.", flush=True)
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
                        f"passes_skipped={snapshot_metrics['passes_skipped']}",
                        flush=True,
                    )
                    remaining = 15 - (time.monotonic() - started)
                    if remaining > 0:
                        stop_event.wait(remaining)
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
            solana_tracker_worker,
            kol_wallet_worker,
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
