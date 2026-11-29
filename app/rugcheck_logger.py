import json
import logging
import math
import os
import re
import sqlite3
import socket
import threading
import time
import traceback
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from dotenv import load_dotenv
from app.mint_authority import rugcheck_authority_evidence
from app.rugcheck_evidence import (
    classify_source_timestamp,
    validate_report_identity,
)
from app.token_creation import is_solana_public_key
from app.rule_schedule import apply_volume_schedule
from app.frozen_rule_fields import validate_frozen_rule_fields
from app.db import (
    DB_PATH,
    SQLITE_BUSY_TIMEOUT_MS,
    SQLITE_RUNTIME_BUSY_TIMEOUT_MS,
    _schema_initialization_lock,
    connect_runtime,
    coordinate_database_writes,
    initialize_candidate_tracking_exclusion_schema,
    run_write_transaction,
    runtime_schema_is_bootstrapped,
)
from app.callout_rechecks import enqueue_latest_callout_recheck
from app.migration_enrichment import (
    record_stage_request,
    stage_retry_at,
)


ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env", override=False)
RULE_PATH = ROOT / "config" / "frozen_rule_b.json"
COLLECTION_CONFIG_PATH = ROOT / "config" / "collection.json"
ERROR_LOG_PATH = ROOT / "logs" / "rugcheck_errors.log"
RUGCHECK_URL = "https://api.rugcheck.xyz/v1/tokens/{}/report"
RUGCHECK_DNS_MAX_ATTEMPTS = 3
RUGCHECK_DNS_RETRY_BASE_SECONDS = 0.5
RUGCHECK_DNS_RETRY_MAX_SECONDS = 2.0
RUGCHECK_DNS_BACKOFF_BASE_SECONDS = 30.0
RUGCHECK_DNS_BACKOFF_MAX_SECONDS = 300.0
# The shared request pacer below still enforces the provider's three-second
# minimum. Poll the durable queue more frequently so a newly received
# migration can start as soon as that pacer allows it.
CHECK_INTERVAL_SECONDS = 1
REQUEST_INTERVAL_SECONDS = 3
MAX_MINTS_PER_PASS = 6
MAX_MIGRATIONS_PER_PASS = 1
MIGRATION_HTTP_400_MAX_ATTEMPTS = 3
MIGRATION_HTTP_400_RETRY_BASE_SECONDS = 0
MIGRATION_HTTP_400_RETRY_MAX_SECONDS = 0
MIGRATION_REPORT_MAX_ATTEMPTS = 3
MIGRATION_REPORT_RETRY_BASE_SECONDS = 0
MIGRATION_REPORT_RETRY_MAX_SECONDS = 0
RECENT_SNAPSHOT_WINDOW = timedelta(minutes=3)
HEADERS = {"Accept": "application/json"}
_SCHEMA_READY_PATHS = set()
LOGGER = logging.getLogger(__name__)
_DNS_BACKOFF_LOCK = threading.Lock()
_DNS_BACKOFF_FAILURES = 0
_DNS_BACKOFF_UNTIL = 0.0


def _request_headers():
    headers = dict(HEADERS)
    api_key = os.getenv("RUGCHECK_API_KEY", "").strip()
    if api_key:
        headers["X-API-KEY"] = api_key
    return headers
TOKEN_CHECKS_SCHEMA = """
CREATE TABLE IF NOT EXISTS token_checks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mint TEXT UNIQUE,
    snapshot_id INTEGER,
    checked_at TEXT,
    seconds_since_snapshot REAL,
    http_status INTEGER,
    ds_liquidity_usd REAL,
    ds_mcap REAL,
    score INTEGER,
    score_normalised REAL,
    rugged INTEGER,
    mint_authority_active INTEGER,
    freeze_authority_active INTEGER,
    creator TEXT,
    creator_balance_pct REAL,
    total_holders INTEGER,
    total_market_liquidity REAL,
    total_lp_providers INTEGER,
    graph_insiders INTEGER,
    insider_holders_in_top20 INTEGER,
    pool_held_pct REAL,
    top1_nonpool_pct REAL,
    top5_nonpool_pct REAL,
    top10_nonpool_pct REAL,
    danger_risk_count INTEGER,
    warn_risk_count INTEGER,
    risks_json TEXT,
    creator_tokens_count INTEGER,
    launchpad TEXT,
    top_holders_json TEXT
)
"""


INSERT_TOKEN_CHECK = """
INSERT OR IGNORE INTO token_checks (
    mint, snapshot_id, checked_at, seconds_since_snapshot, http_status,
    ds_liquidity_usd, ds_mcap, score, score_normalised, rugged,
    mint_authority_active, freeze_authority_active, creator,
    creator_balance_pct, total_holders, total_market_liquidity,
    total_lp_providers, graph_insiders, insider_holders_in_top20,
    pool_held_pct, top1_nonpool_pct, top5_nonpool_pct, top10_nonpool_pct,
    danger_risk_count, warn_risk_count, risks_json, creator_tokens_count,
    launchpad, top_holders_json
) VALUES (
    :mint, :snapshot_id, :checked_at, :seconds_since_snapshot, :http_status,
    :ds_liquidity_usd, :ds_mcap, :score, :score_normalised, :rugged,
    :mint_authority_active, :freeze_authority_active, :creator,
    :creator_balance_pct, :total_holders, :total_market_liquidity,
    :total_lp_providers, :graph_insiders, :insider_holders_in_top20,
    :pool_held_pct, :top1_nonpool_pct, :top5_nonpool_pct, :top10_nonpool_pct,
    :danger_risk_count, :warn_risk_count, :risks_json, :creator_tokens_count,
    :launchpad, :top_holders_json
)
"""
INSERT_SECURITY_OBSERVATION = """
INSERT OR IGNORE INTO security_observations (
    snapshot_id, mint, observed_at, source_timestamp, http_status,
    seconds_since_snapshot, ds_liquidity_usd, ds_mcap, score,
    score_normalised, rugged, mint_authority_active, freeze_authority_active,
    creator, creator_balance_pct, total_holders, total_market_liquidity,
    total_lp_providers, graph_insiders, insider_holders_in_top20,
    pool_held_pct, top1_nonpool_pct, top5_nonpool_pct, top10_nonpool_pct,
    danger_risk_count, warn_risk_count, risks_json, creator_tokens_count,
    launchpad, top_holders_json, report_json, report_parse_status,
    report_semantic_status, report_freshness_status,
    report_validation_json, source_timestamp_field,
    lp_lock_evidence_json, authority_evidence_json, error_category,
    error_details
) VALUES (
    :snapshot_id, :mint, :observed_at, :source_timestamp, :http_status,
    :seconds_since_snapshot, :ds_liquidity_usd, :ds_mcap, :score,
    :score_normalised, :rugged, :mint_authority_active,
    :freeze_authority_active, :creator, :creator_balance_pct, :total_holders,
    :total_market_liquidity, :total_lp_providers, :graph_insiders,
    :insider_holders_in_top20, :pool_held_pct, :top1_nonpool_pct,
    :top5_nonpool_pct, :top10_nonpool_pct, :danger_risk_count,
    :warn_risk_count, :risks_json, :creator_tokens_count, :launchpad,
    :top_holders_json, :report_json, :report_parse_status,
    :report_semantic_status, :report_freshness_status,
    :report_validation_json, :source_timestamp_field,
    :lp_lock_evidence_json, :authority_evidence_json, :error_category,
    :error_details
)
"""


def utc_now():
    return datetime.now(timezone.utc)


def append_error():
    message = _sanitize_error_text(traceback.format_exc())
    message = f"{utc_now().isoformat()}\n{message[:3000]}\n"
    try:
        ERROR_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        with ERROR_LOG_PATH.open("a", encoding="utf-8") as error_log:
            error_log.write(message)
    except OSError as error:
        print(
            f"Could not write RugCheck error log: {type(error).__name__}\n{message}",
            flush=True,
        )


_SECRET_ASSIGNMENT = re.compile(
    r"(?i)([\"']?(?:authorization|api[_-]?key|access[_-]?token|"
    r"refresh[_-]?token|token|secret|password|webhook|cookie)[\"']?"
    r"\s*[=:]\s*[\"']?)([^\s,;&\"']+)"
)
_BEARER_VALUE = re.compile(r"(?i)\bBearer\s+[^\s,;]+")
_AUTHORIZATION_HEADER = re.compile(
    r"(?im)(authorization\s*[:=]\s*)[^\r\n,;]+"
)
_URL_CREDENTIALS = re.compile(r"(?i)(https?://)[^/@\s:]+:[^/@\s]+@")


def _sanitize_error_text(value):
    """Redact common credential forms before an error reaches persistent logs."""
    text = str(value)
    text = _AUTHORIZATION_HEADER.sub(r"\1[REDACTED]", text)
    text = _BEARER_VALUE.sub("Bearer [REDACTED]", text)
    text = _SECRET_ASSIGNMENT.sub(r"\1[REDACTED]", text)
    return _URL_CREDENTIALS.sub(r"\1[REDACTED]@", text)[:3000]


def _error_observation(
    category, *, status=None, exception=None, content_type=None,
    provider_error=None,
):
    """Return bounded diagnostic metadata for a provider error."""
    details = {}
    if isinstance(status, int) and not isinstance(status, bool):
        details["http_status"] = status
        try:
            details["reason_phrase"] = HTTPStatus(status).phrase
        except ValueError:
            pass
    if exception is not None:
        details["exception_type"] = type(exception).__name__[:80]
    if isinstance(content_type, str):
        media_type = content_type.split(";", 1)[0].strip().lower()
        if re.fullmatch(r"[a-z0-9.+-]{1,64}/[a-z0-9.+-]{1,64}", media_type):
            details["content_type"] = media_type
    if isinstance(provider_error, str) and provider_error.strip():
        details["provider_error"] = _sanitize_error_text(
            provider_error.strip()
        )[:300]
    return {"category": category[:40], "details": details}


def _response_content_type(response):
    headers = getattr(response, "headers", None)
    if not isinstance(headers, dict) and not hasattr(headers, "get"):
        return None
    return headers.get("content-type") or headers.get("Content-Type")


def _response_error_message(response):
    """Extract the documented error string, with a bounded text fallback."""
    try:
        payload = response.json()
    except (ValueError, TypeError):
        payload = None
    if isinstance(payload, dict):
        message = payload.get("error")
        if isinstance(message, str):
            return message[:1000]
    try:
        body = response.text
    except Exception:
        return None
    return body[:1000] if isinstance(body, str) and body.strip() else None


def _persistable_error(error_info):
    if not isinstance(error_info, dict):
        return None, None
    category = error_info.get("category")
    details = error_info.get("details")
    if not isinstance(category, str) or not re.fullmatch(
        r"[a-z_]{1,40}", category
    ) or not isinstance(details, dict):
        return None, None
    allowed = {
        "http_status", "reason_phrase", "exception_type", "content_type",
        "semantic_status", "validation_reason", "hostname", "attempt",
        "retry_after_seconds", "dns_errno", "provider_error",
    }
    safe = {}
    for key, value in details.items():
        if key not in allowed:
            continue
        if key == "http_status":
            if isinstance(value, int) and not isinstance(value, bool):
                safe[key] = value
        elif key == "provider_error":
            if isinstance(value, str) and len(value) <= 300:
                safe[key] = value
        elif key in {"reason_phrase", "exception_type", "content_type",
                     "semantic_status", "validation_reason", "hostname"}:
            if isinstance(value, str) and len(value) <= 120 and re.fullmatch(
                r"[A-Za-z0-9_.-]*" if key == "hostname"
                else r"[A-Za-z0-9_./+ -]*", value
            ):
                safe[key] = value
        elif key in {"attempt", "dns_errno"}:
            if isinstance(value, int) and not isinstance(value, bool):
                safe[key] = value
        elif key == "retry_after_seconds":
            if (
                isinstance(value, (int, float))
                and not isinstance(value, bool)
                and math.isfinite(value)
                and 0 <= value <= RUGCHECK_DNS_BACKOFF_MAX_SECONDS
            ):
                safe[key] = round(float(value), 3)
    encoded = json.dumps(safe, ensure_ascii=True, separators=(",", ":"))
    return category, encoded[:512]


def _initialize_database_schema(connection):
    with _schema_initialization_lock(DB_PATH), coordinate_database_writes(
        connection,
        component="rugcheck_schema",
        operation="initialize_rugcheck_schema",
    ):
        connection.execute(f"PRAGMA busy_timeout = {SQLITE_BUSY_TIMEOUT_MS}")
        connection.execute(TOKEN_CHECKS_SCHEMA)
        connection.execute(
            """CREATE TABLE IF NOT EXISTS security_observations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    snapshot_id INTEGER NOT NULL UNIQUE,
                    mint TEXT NOT NULL,
                    observed_at TEXT NOT NULL,
                    source_timestamp TEXT,
                    http_status INTEGER,
                    seconds_since_snapshot REAL,
                    ds_liquidity_usd REAL,
                    ds_mcap REAL,
                    score INTEGER,
                    score_normalised REAL,
                    rugged INTEGER,
                    mint_authority_active INTEGER,
                    freeze_authority_active INTEGER,
                    creator TEXT,
                    creator_balance_pct REAL,
                    total_holders INTEGER,
                    total_market_liquidity REAL,
                    total_lp_providers INTEGER,
                    graph_insiders INTEGER,
                    insider_holders_in_top20 INTEGER,
                    pool_held_pct REAL,
                    top1_nonpool_pct REAL,
                    top5_nonpool_pct REAL,
                    top10_nonpool_pct REAL,
                    danger_risk_count INTEGER,
                    warn_risk_count INTEGER,
                    risks_json TEXT,
                    creator_tokens_count INTEGER,
                    launchpad TEXT,
                    top_holders_json TEXT,
                    report_json TEXT,
                    report_parse_status TEXT,
                    report_semantic_status TEXT,
                    report_freshness_status TEXT,
                    report_validation_json TEXT,
                    source_timestamp_field TEXT,
                    lp_lock_evidence_json TEXT,
                    authority_evidence_json TEXT,
                    error_category TEXT,
                    error_details TEXT
                )"""
        )
        security_columns = {
            row[1] for row in connection.execute(
                "PRAGMA table_info(security_observations)"
            )
        }
        for column in (
            "report_parse_status",
            "lp_lock_evidence_json",
            "authority_evidence_json",
            "report_semantic_status",
            "report_freshness_status",
            "report_validation_json",
            "source_timestamp_field",
            "error_category",
            "error_details",
        ):
            if column not in security_columns:
                connection.execute(
                    "ALTER TABLE security_observations "
                    f"ADD COLUMN {column} TEXT"
                )
        connection.execute(
            """CREATE INDEX IF NOT EXISTS idx_security_observations_mint_time
            ON security_observations (mint, observed_at)"""
        )
        initialize_candidate_tracking_exclusion_schema(connection)
        connection.commit()


def initialize_schema():
    connection = connect_runtime(
        DB_PATH, validate_schema=runtime_schema_is_bootstrapped()
    )
    try:
        _initialize_database_schema(connection)
    finally:
        connection.close()


def _validate_database_schema(connection):
    tables = {
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    required_tables = {
        "token_checks",
        "security_observations",
        "candidate_tracking_exclusions",
    }
    missing_tables = sorted(required_tables - tables)
    if missing_tables:
        raise RuntimeError(
            "RugCheck runtime schema is incomplete; run the supervised "
            f"schema bootstrap first. Missing tables: {', '.join(missing_tables)}."
        )
    columns = {
        row[1]
        for row in connection.execute(
            "PRAGMA table_info(security_observations)"
        )
    }
    required_columns = {
        "report_parse_status",
        "lp_lock_evidence_json",
        "authority_evidence_json",
        "report_semantic_status",
        "report_freshness_status",
        "report_validation_json",
        "source_timestamp_field",
        "error_category",
        "error_details",
    }
    missing_columns = sorted(required_columns - columns)
    if missing_columns:
        raise RuntimeError(
            "RugCheck runtime schema is incomplete; run the supervised "
            f"schema bootstrap first. Missing columns: {', '.join(missing_columns)}."
        )


def open_database():
    connection = connect_runtime(
        DB_PATH, validate_schema=runtime_schema_is_bootstrapped()
    )
    try:
        path_key = str(Path(DB_PATH).resolve())
        if path_key not in _SCHEMA_READY_PATHS:
            _validate_database_schema(connection)
            _SCHEMA_READY_PATHS.add(path_key)
        connection.execute(
            f"PRAGMA busy_timeout = {SQLITE_RUNTIME_BUSY_TIMEOUT_MS}"
        )
        # Migration candidate selection uses named row access and dict(row).
        # Keep normal tuple iteration available to the legacy candidate query.
        connection.row_factory = sqlite3.Row
        return connection
    except Exception:
        connection.close()
        raise


def load_security_observation_interval():
    with COLLECTION_CONFIG_PATH.open(encoding="utf-8") as config_file:
        config = json.load(config_file)
    security = config.get("security", {})
    if not isinstance(security, dict):
        raise ValueError("collection.json security settings must be an object.")
    interval = security.get("minimum_observation_interval_minutes", 10)
    if (
        isinstance(interval, bool)
        or not isinstance(interval, (int, float))
        or interval <= 0
    ):
        raise ValueError(
            "security.minimum_observation_interval_minutes must be positive."
        )
    return float(interval)


def load_rule(now=None):
    with RULE_PATH.open(encoding="utf-8") as rule_file:
        rule = json.load(rule_file)
    if rule.get("group") != "pool" or not isinstance(rule.get("conditions"), list):
        raise ValueError("frozen_rule_b.json must describe a pool rule.")
    validate_frozen_rule_fields(rule)
    for condition in rule["conditions"]:
        if condition.get("op") not in {">=", "<=", "=="}:
            raise ValueError(
                f"Unsupported frozen-rule operator: {condition.get('op')!r}"
            )
    return apply_volume_schedule(rule, now=now)


_VOLUME_RULE_FIELDS = frozenset({
    "volume_h24_usd", "volume_to_market_cap_h24",
})


def _rugcheck_candidate_conditions(conditions):
    """RugCheck report selection must not apply the ST-owned volume gate."""
    return [
        condition for condition in conditions
        if condition.get("field") not in _VOLUME_RULE_FIELDS
    ]


def select_candidates(
    connection,
    conditions,
    minimum_interval_minutes=10,
):
    # Volume eligibility is evaluated by the callout gate from Solana
    # Tracker market evidence. It must never determine whether RugCheck is run.
    conditions = _rugcheck_candidate_conditions(conditions)
    lifecycle_table = connection.execute(
        """SELECT 1 FROM sqlite_master
        WHERE type='table' AND name='token_lifecycle_observations'"""
    ).fetchone()
    if lifecycle_table is None:
        return []
    cutoff = (utc_now() - RECENT_SNAPSHOT_WINDOW).isoformat()
    observation_cutoff = (
        utc_now() - timedelta(minutes=minimum_interval_minutes)
    ).isoformat()
    rows = connection.execute(
        """WITH recent_pool_snapshots AS (
            SELECT id, mint, ts, liquidity_usd, market_cap_usd, buys_h24,
                   sells_h24, price_change_m5_pct,
                   price_change_h1_pct,
                   ROW_NUMBER() OVER (
                       PARTITION BY mint ORDER BY ts DESC, id DESC
                   ) AS recency
            FROM snapshots
            WHERE ts >= ?
              AND found = 1
              AND market_source = 'solana_tracker'
              AND market_cap_usd <= 100000
              AND pairing_status = 'verified_exact_mint'
              AND target_token_mint = mint
              AND liquidity_usd IS NOT NULL
              AND mint IS NOT NULL
              AND EXISTS (
                  SELECT 1 FROM token_lifecycle_observations lifecycle
                  WHERE lifecycle.snapshot_id=snapshots.id
                    AND lifecycle.mint=snapshots.mint
                    AND lifecycle.launchpad='pump.fun'
                    AND lifecycle.status='MIGRATED_CONFIRMED'
                    AND lifecycle.destination_pool=snapshots.pair_address
                    AND json_valid(lifecycle.evidence_json)
                    AND lifecycle.source='pumpportal'
                    AND lifecycle.migration_signature IS NOT NULL
                    AND json_type(lifecycle.evidence_json,
                        '$.pumpportal_migration_event')='true'
                    AND json_extract(lifecycle.evidence_json,
                         '$.event.txType')='migrate'
                    AND json_extract(lifecycle.evidence_json,
                         '$.event.mint')=snapshots.mint
                    AND json_extract(lifecycle.evidence_json,
                         '$.event.signature')=lifecycle.migration_signature
                    AND json_extract(lifecycle.evidence_json,
                         '$.event.pool')=lifecycle.destination_pool
                    AND json_extract(lifecycle.evidence_json,
                         '$.received_at')=lifecycle.observed_at
                    AND datetime(lifecycle.observed_at)<=datetime(snapshots.ts)
              )
              AND NOT EXISTS (
                  SELECT 1 FROM candidate_tracking_exclusions x
                  WHERE x.mint=snapshots.mint
              )
        )
        SELECT s.id, s.mint, s.ts, s.liquidity_usd, s.market_cap_usd,
               s.buys_h24, s.sells_h24, s.price_change_m5_pct,
               s.price_change_h1_pct
        FROM recent_pool_snapshots AS s
        WHERE s.recency = 1
          AND NOT EXISTS (
              SELECT 1 FROM security_observations AS o
              WHERE o.snapshot_id = s.id
          )
          AND NOT EXISTS (
              SELECT 1 FROM security_observations AS recent
              WHERE recent.mint = s.mint
                AND recent.observed_at >= ?
          )
        ORDER BY s.ts ASC, s.id ASC""",
        (cutoff, observation_cutoff),
    ).fetchall()

    candidates = []
    for (
        snapshot_id, mint, ts, liquidity_usd, mcap, buys_h24, sells_h24,
        price_change_m5_pct, price_change_h1_pct,
    ) in rows:
        txns_h24 = (
            buys_h24 + sells_h24
            if buys_h24 is not None and sells_h24 is not None
            else None
        )
        ratio = (
            buys_h24 / txns_h24
            if buys_h24 is not None
            and sells_h24 is not None
            and txns_h24 > 0
            else None
        )
        values = {
            "liquidity_usd": liquidity_usd,
            "buy_ratio_h24": ratio,
            "price_change_m5_pct": finite_number_or_none(
                price_change_m5_pct
            ),
            "price_change_h1_pct": finite_number_or_none(
                price_change_h1_pct
            ),
        }
        qualifies = True
        for condition in conditions:
            value = values[condition["field"]]
            if value is None:
                qualifies = False
                break
            if condition["op"] == ">=" and value < condition["value"]:
                qualifies = False
                break
            if condition["op"] == "<=" and value > condition["value"]:
                qualifies = False
                break
            if condition["op"] == "==" and value != condition["value"]:
                qualifies = False
                break
        if qualifies:
            candidates.append(
                {
                    "snapshot_id": snapshot_id,
                    "mint": mint,
                    "ts": ts,
                    "liquidity_usd": liquidity_usd,
                    "mcap": mcap,
                    "known_pool_addresses": known_pool_addresses_for_mint(
                        connection, mint
                    ),
                }
            )
    return candidates


def select_migration_candidates(connection, now=None, limit=MAX_MINTS_PER_PASS):
    """Prioritize RugCheck on received migrations, independent of pool rules."""
    now = now or utc_now()
    now_text = now.isoformat()
    # Keep a valid migration report reusable for the same two-minute window
    # enforced by the callout RugCheck gate. This prevents the old 60-second
    # refresh loop from issuing duplicate reports while enrichment is pending.
    stale_before = (now - timedelta(minutes=2)).isoformat()
    rows = connection.execute(
        """SELECT j.event_id,j.mint,j.event_received_at,
                  j.holder_attempt_count,
                  (SELECT s.id FROM snapshots s WHERE s.mint=j.mint
                   ORDER BY datetime(s.ts) DESC,s.id DESC LIMIT 1) AS snapshot_id,
                  (SELECT s.ts FROM snapshots s WHERE s.mint=j.mint
                   ORDER BY datetime(s.ts) DESC,s.id DESC LIMIT 1) AS snapshot_ts,
                  (SELECT s.liquidity_usd FROM snapshots s WHERE s.mint=j.mint
                     AND s.found=1 ORDER BY datetime(s.ts) DESC,s.id DESC LIMIT 1)
                     AS liquidity_usd,
                  (SELECT s.market_cap_usd FROM snapshots s WHERE s.mint=j.mint
                     AND s.found=1 ORDER BY datetime(s.ts) DESC,s.id DESC LIMIT 1)
                     AS mcap,
                  (SELECT s.buys_h24 FROM snapshots s WHERE s.mint=j.mint
                     AND s.found=1 ORDER BY datetime(s.ts) DESC,s.id DESC LIMIT 1)
                     AS buys_h24,
                  (SELECT s.sells_h24 FROM snapshots s WHERE s.mint=j.mint
                     AND s.found=1 ORDER BY datetime(s.ts) DESC,s.id DESC LIMIT 1)
                     AS sells_h24
           FROM migration_enrichment_jobs j
           WHERE j.search_status IN ('pending','complete')
             AND j.holder_status IN ('pending','complete')
             AND j.event_id NOT LIKE 'pre:%'
             -- Do not let migrations without their initial snapshot consume
             -- the bounded batch. They cannot be checked yet and otherwise
             -- can hold up every migration behind them.
             AND EXISTS (
                 SELECT 1 FROM snapshots available_snapshot
                 WHERE available_snapshot.mint=j.mint
             )
             AND (j.holder_next_attempt_at IS NULL
                  OR datetime(j.holder_next_attempt_at)<=datetime(?))
             AND (
                 j.holder_status='pending'
                 OR NOT EXISTS (
                     SELECT 1
                     FROM security_observations security
                     WHERE security.mint=j.mint
                       AND datetime(security.observed_at)>datetime(?)
                       AND security.report_parse_status='valid'
                       AND security.report_semantic_status IN ('valid','partial')
                 )
             )
           -- Give migrations without a RugCheck attempt the next provider
           -- slot, newest first. The worker reselects after each request so
           -- fresh events do not wait behind a batch of older queue entries.
           ORDER BY
             CASE
               WHEN j.holder_status='pending'
                    AND j.search_status='complete'
                    AND (j.fee_status='pending' OR j.dex_status='pending')
                 THEN 0
               WHEN j.holder_status='pending'
                    AND j.holder_attempt_count=0
                 THEN 1
               WHEN j.holder_status='pending' THEN 2
               ELSE 3
             END,
             CASE WHEN j.holder_status='pending'
                            AND j.holder_attempt_count=0
                  THEN datetime(j.event_received_at) END DESC,
             CASE WHEN j.holder_status='pending'
                            AND j.holder_attempt_count>0
                  THEN datetime(j.holder_next_attempt_at) END,
             datetime(j.event_received_at),j.event_id
           LIMIT ?""",
        (now_text, stale_before, max(1, int(limit))),
    ).fetchall()
    candidates = []
    for row in rows:
        item = dict(row)
        if item.get("snapshot_id") is None or item.get("snapshot_ts") is None:
            continue
        buys = item.get("buys_h24")
        sells = item.get("sells_h24")
        txns = buys + sells if buys is not None and sells is not None else 0
        item.update({
            "ts": item["snapshot_ts"],
            "known_pool_addresses": known_pool_addresses_for_mint(
                connection, item["mint"]
            ),
            "migration_enrichment_event_id": item["event_id"],
            "buy_ratio_h24": buys / txns if txns > 0 else None,
        })
        candidates.append(item)
    return candidates


def known_pool_addresses_for_mint(connection, mint):
    """Return pool addresses Hunter has already associated with this mint.

    This is a bounded local cross-check, not an on-chain verification of a
    pool account. Historical snapshot pairs are included for databases that
    predate the dedicated ``pools`` table population.
    """
    addresses = set()
    tables = {
        row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    if "pools" in tables:
        columns = {
            row[1] for row in connection.execute("PRAGMA table_info(pools)")
        }
        if {"pool_address", "mint"}.issubset(columns):
            addresses.update(
                row[0] for row in connection.execute(
                    "SELECT pool_address FROM pools WHERE mint=?",
                    (mint,),
                )
                if isinstance(row[0], str) and row[0]
            )
    if "snapshots" in tables:
        columns = {
            row[1] for row in connection.execute("PRAGMA table_info(snapshots)")
        }
        if {"pair_address", "mint", "found"}.issubset(columns):
            addresses.update(
                row[0] for row in connection.execute(
                    """SELECT DISTINCT pair_address FROM snapshots
                    WHERE mint=? AND found=1 AND pair_address IS NOT NULL
                      AND pair_address!=''""",
                    (mint,),
                )
                if isinstance(row[0], str) and row[0]
            )
    for table, pool_fields in (
        ("token_lifecycle_observations", ("destination_pool",)),
    ):
        if table not in tables:
            continue
        columns = {
            row[1] for row in connection.execute(f"PRAGMA table_info({table})")
        }
        available = [field for field in pool_fields if field in columns]
        if "mint" in columns and available:
            select_fields = ", ".join(f'"{field}"' for field in available)
            addresses.update(
                address
                for row in connection.execute(
                    f"SELECT {select_fields} FROM {table} WHERE mint=?",
                    (mint,),
                )
                for address in row
                if isinstance(address, str) and address
            )
    return sorted(addresses)


def integer_or_none(value):
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def nonnegative_integer_or_none(value):
    number = integer_or_none(value)
    return number if number is not None and number >= 0 else None


def number_or_none(value):
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        return None
    return value if math.isfinite(value) else None


def finite_number_or_none(value):
    number = number_or_none(value)
    return number if number is not None and math.isfinite(number) else None


def lp_lock_evidence(
    report, expected_mint, source_timestamp=None, observed_at=None,
    known_pool_addresses=None, source_timestamp_field_present=None,
    source_timestamp_field_name=None, http_status=None,
    report_parse_status=None,
):
    """Retain market-scoped RugCheck LP claims without promoting them to facts.

    RugCheck's official full-report route publishes no response schema. The
    source keys and their values therefore remain provider claims. Hunter only
    validates exact mint membership, public-key syntax, value shape, and
    whether the reported market address appears in Hunter's own observed-pool
    history. This does not verify pool state or a lock on chain.
    """
    timestamp_field_present = (
        source_timestamp is not None
        if source_timestamp_field_present is None
        else source_timestamp_field_present
    )
    timestamp_status = classify_source_timestamp(
        source_timestamp, timestamp_field_present, observed_at
    )
    base = {
        "source": "rugcheck_v1_report",
        "source_endpoint": "/v1/tokens/{mint}/report",
        "evidence_class": "provider_claim_not_independently_verified",
        "token_mint": expected_mint,
        "source_timestamp": source_timestamp,
        "source_timestamp_field": source_timestamp_field_name,
        "observed_at": observed_at,
        "http_status": http_status,
        "report_parse_status": report_parse_status,
        "source_timestamp_status": timestamp_status,
        "freshness_limit": "not_defined_by_published_full_report_contract",
        "currentness_status": (
            "unbounded_age" if timestamp_status == "timestamped_unbounded"
            else "insufficient_timestamp" if timestamp_status in {"missing", "null"}
            else "invalid_or_future_timestamp"
        ),
        "known_pool_addresses": (
            sorted({item for item in known_pool_addresses if isinstance(item, str)})
            if isinstance(known_pool_addresses, (list, tuple, set)) else None
        ),
        "status": "unavailable",
        "reason": None,
        "markets": [],
        "malformed_market_count": 0,
        "burn_status": "unsupported_no_verified_burn_evidence",
    }
    if not isinstance(report, dict):
        base.update(status="invalid", reason="report_not_object")
        return base
    if not is_solana_public_key(expected_mint):
        base.update(status="invalid", reason="requested_mint_invalid")
        return base
    if report.get("mint") != expected_mint:
        base.update(
            status="invalid", reason=(
                "missing_report_mint" if not report.get("mint")
                else "report_mint_mismatch"
            )
        )
        return base
    markets = report.get("markets")
    if markets is None:
        base["reason"] = "markets_missing_or_null"
        return base
    if not isinstance(markets, list):
        base.update(status="invalid", reason="markets_not_array")
        return base

    matching_market_count = 0
    for market in markets:
        if not isinstance(market, dict):
            base["malformed_market_count"] += 1
            continue
        if expected_mint not in (market.get("mintA"), market.get("mintB")):
            continue
        matching_market_count += 1
        pool_address = market.get("pubkey")
        lp = market.get("lp")
        base_mint = market.get("mintA")
        quote_mint = market.get("mintB")
        if (
            not is_solana_public_key(base_mint)
            or not is_solana_public_key(quote_mint)
            or not isinstance(pool_address, str)
            or not is_solana_public_key(pool_address)
        ):
            base["malformed_market_count"] += 1
            continue
        if not isinstance(lp, dict):
            base["malformed_market_count"] += 1
            continue

        def nonnegative_field(field, maximum=None):
            if field not in lp:
                return None, "missing"
            raw_value = lp[field]
            if raw_value is None:
                return None, "null"
            numeric = finite_number_or_none(raw_value)
            if numeric is None:
                return None, "malformed"
            if numeric < 0 or (maximum is not None and numeric > maximum):
                return None, "invalid"
            return numeric, "available"

        locked_amount, amount_status = nonnegative_field("lpLocked")
        percentage, percentage_status = nonnegative_field("lpLockedPct")
        locked_usd, usd_status = nonnegative_field("lpLockedUSD")
        if percentage_status in {"malformed", "invalid"}:
            lock_status = "invalid"
        elif percentage_status == "available":
            # Prefer the percent field on its own; amount and USD fields may
            # have different units or semantics and are retained separately.
            lock_status = (
                "provider_reported_nonzero_value" if percentage > 0
                else "provider_reported_zero_value"
            )
        elif amount_status in {"malformed", "invalid"}:
            lock_status = "invalid"
        elif amount_status == "available":
            lock_status = (
                "provider_reported_nonzero_value" if locked_amount > 0
                else "provider_reported_zero_value"
            )
        else:
            lock_status = "unknown"

        other_mint = (
            quote_mint if base_mint == expected_mint
            else base_mint if quote_mint == expected_mint
            else None
        )
        lp_mint = market.get("mintLP")
        if lp_mint is None:
            lp_mint_status = "missing"
        elif not is_solana_public_key(lp_mint):
            lp_mint_status = "invalid_address_format"
        else:
            lp_mint_status = "provider_reported_address_format_valid_not_on_chain_verified"
        known_pools = base["known_pool_addresses"]
        if known_pools is None:
            pool_attribution = "not_cross_checked"
        elif pool_address in known_pools:
            pool_attribution = "matches_hunter_observed_pool"
        else:
            pool_attribution = "not_found_in_hunter_observed_pool_history"

        amount_unit = "provider_reported_value_unit_unverified"
        base["markets"].append({
            "pool_address": pool_address,
            "pool_address_status": "provider_reported_valid_solana_key_format",
            "pool_attribution_status": pool_attribution,
            "token_mint": expected_mint,
            "other_mint": other_mint,
            "lp_mint": lp_mint,
            "lp_asset_identity_status": lp_mint_status,
            "lock_status": lock_status,
            "lp_locked": {
                "value": locked_amount,
                "unit": amount_unit,
                "unit_status": "unsupported_by_published_full_report_schema",
            } if locked_amount is not None else None,
            "lp_locked_pct": {
                "value": percentage,
                "unit": "provider_reported_numeric_value",
                "unit_status": "scale_denominator_and_formula_unverified",
            } if percentage is not None and percentage >= 0 else None,
            "lp_locked_pct_denominator": None,
            "lp_locked_pct_denominator_status": "unsupported",
            "lp_locked_usd": {
                "value": locked_usd,
                "unit": "USD_by_field_name_only",
                "unit_status": "provider_contract_semantics_unverified",
            } if locked_usd is not None else None,
            "lock_amount_status": (
                amount_status
            ),
            "lock_percentage_status": percentage_status,
            "lock_value_status": usd_status,
            "lock_expiry": None,
            "lock_expiry_status": "unsupported",
            "burn_status": "unsupported",
            "verification_status": "provider_claim_not_on_chain_verified",
            "currentness_status": base["currentness_status"],
            "interpretation_limit": (
                "Provider report field only. Pool state, LP asset relationship, "
                "locker ownership, lock state, denominator, and burn state are "
                "not independently verified."
            ),
        })

    unique_markets = {}
    conflicting_pools = set()
    for market in base["markets"]:
        pool_address = market["pool_address"]
        previous = unique_markets.get(pool_address)
        if previous is None:
            unique_markets[pool_address] = market
            continue
        comparison_fields = (
            "token_mint", "other_mint", "lp_mint", "lock_status",
            "lp_locked", "lp_locked_pct", "lp_locked_usd",
            "pool_attribution_status", "lp_asset_identity_status",
        )
        if any(previous[field] != market[field] for field in comparison_fields):
            conflicting_pools.add(pool_address)
    for pool_address in conflicting_pools:
        unique_markets[pool_address]["lock_status"] = "conflicting"
    if any(market["lock_status"] == "conflicting" for market in unique_markets.values()):
        conflicting_pools.update(
            market["pool_address"] for market in unique_markets.values()
            if market["lock_status"] == "conflicting"
        )
    base["markets"] = list(unique_markets.values())

    if base["markets"]:
        base["status"] = (
            "conflicting" if conflicting_pools
            else "partial" if base["malformed_market_count"]
            else "available"
        )
        if base["malformed_market_count"]:
            base["reason"] = "some_markets_malformed_or_unattributable"
    elif matching_market_count:
        base.update(status="invalid", reason="matching_market_not_attributable")
    else:
        base["reason"] = "no_matching_token_markets"
    return base


def active_or_none(report, field):
    authority = rugcheck_authority_evidence(
        report, report.get("mint"), None, None
    )
    output = {
        "mintAuthority": "mint_authority",
        "freezeAuthority": "freeze_authority",
    }.get(field)
    if output is None:
        return None
    status = authority.get(output, {}).get("status")
    if status == "provider_reported_present":
        return 1
    if status == "provider_reported_absent":
        return 0
    return None


def pool_holders_data(report):
    known_accounts = report.get("knownAccounts")
    known_accounts = known_accounts if isinstance(known_accounts, dict) else {}
    pool_account_addresses = {
        address
        for address, details in known_accounts.items()
        if isinstance(details, dict)
        and isinstance(details.get("type"), str)
        and details["type"].upper() in {"AMM", "LOCKER"}
    }
    market_addresses = set()
    markets = report.get("markets")
    if isinstance(markets, list):
        market_addresses.update(
        market["pubkey"]
        for market in markets
        if isinstance(market, dict) and isinstance(market.get("pubkey"), str)
        )

    holders = report.get("topHolders")
    holders_valid = (
        isinstance(holders, list)
        and bool(holders)
        and all(isinstance(holder, dict) for holder in holders)
    )
    holders = holders if isinstance(holders, list) else []
    normalized_holders = []
    for holder in holders:
        if not isinstance(holder, dict):
            # Keep an explicit placeholder so downstream mandatory
            # concentration checks know the provider's holder list was
            # incomplete instead of silently treating it as full coverage.
            normalized_holders.append({
                "pct": None,
                "owner": None,
                "insider": None,
                "pool": False,
                "coverage_status": "invalid_holder_record",
            })
            continue
        address = holder.get("address")
        owner = holder.get("owner")
        is_pool = (
            address in pool_account_addresses
            or owner in pool_account_addresses
            or owner in market_addresses
        )
        normalized_holders.append(
            {
                "pct": number_or_none(holder.get("pct")),
                "owner": owner,
                "insider": holder.get("insider") if isinstance(holder.get("insider"), bool) else None,
                "pool": is_pool,
            }
        )

    pool_pct_values = [
        holder["pct"]
        for holder in normalized_holders
        if holder["pool"] and holder["pct"] is not None
    ]
    nonpool_owner_percentages = {}
    concentration_coverage_complete = holders_valid
    for holder in normalized_holders:
        if holder["pool"]:
            continue
        owner = holder.get("owner")
        pct = holder.get("pct")
        if (
            not isinstance(owner, str) or not owner.strip()
            or pct is None or pct < 0 or pct > 100
        ):
            concentration_coverage_complete = False
            continue
        owner = owner.strip()
        nonpool_owner_percentages[owner] = (
            nonpool_owner_percentages.get(owner, 0.0) + pct
        )
    nonpool_pct_values = sorted(
        nonpool_owner_percentages.values(), reverse=True
    )
    insider_count = sum(holder["insider"] is True for holder in normalized_holders)

    def sum_first(values, count):
        return sum(values[:count]) if values else None

    return {
        "insider_holders_in_top20": (
            insider_count
            if holders_valid and all(
                isinstance(holder.get("insider"), bool)
                for holder in holders
            )
            else None
        ),
        "pool_held_pct": sum(pool_pct_values) if pool_pct_values else None,
        "top1_nonpool_pct": (
            sum_first(nonpool_pct_values, 1)
            if concentration_coverage_complete and len(nonpool_pct_values) >= 1
            else None
        ),
        "top5_nonpool_pct": (
            sum_first(nonpool_pct_values, 5)
            if concentration_coverage_complete and len(nonpool_pct_values) >= 5
            else None
        ),
        "top10_nonpool_pct": (
            sum_first(nonpool_pct_values, 10)
            if concentration_coverage_complete and len(nonpool_pct_values) >= 10
            else None
        ),
        "top_holders_json": json.dumps(
            normalized_holders, ensure_ascii=False, separators=(",", ":")
        ),
    }


def report_values(report):
    if not isinstance(report, dict):
        raise ValueError("RugCheck report JSON must be an object.")
    if not {
        "token", "score", "score_normalised", "rugged", "mintAuthority",
        "freezeAuthority", "creator", "creatorBalance", "totalHolders",
        "totalMarketLiquidity", "totalLPProviders", "graphInsidersDetected",
        "risks", "creatorTokens", "launchpad", "topHolders", "knownAccounts",
        "markets",
    }.intersection(report):
        raise ValueError("RugCheck report has no recognized data fields.")
    token = report.get("token")
    token = token if isinstance(token, dict) else {}
    creator_balance = number_or_none(report.get("creatorBalance"))
    supply = number_or_none(token.get("supply"))
    creator_balance_pct = (
        creator_balance / supply * 100
        if creator_balance is not None and supply
        else None
    )

    risks = report.get("risks")
    risks_valid = isinstance(risks, list) and all(
        isinstance(risk, dict)
        and all(
            field not in risk or risk[field] is None or isinstance(risk[field], str)
            for field in ("description", "level", "name", "value")
        )
        and (
            "score" not in risk or risk["score"] is None
            or (isinstance(risk["score"], int) and not isinstance(risk["score"], bool))
        )
        for risk in risks
    )
    risks = risks if isinstance(risks, list) else []
    compact_risks = [
        {
            field: risk[field]
            for field in ("description", "level", "name", "score", "value")
            if field in risk
        }
        for risk in risks
        if isinstance(risk, dict)
    ]
    holders_data = pool_holders_data(report)
    creator_tokens = report.get("creatorTokens")
    launchpad = report.get("launchpad")

    return {
        "score": integer_or_none(report.get("score")),
        "score_normalised": integer_or_none(report.get("score_normalised")),
        "rugged": int(report["rugged"]) if isinstance(report.get("rugged"), bool) else None,
        "mint_authority_active": active_or_none(report, "mintAuthority"),
        "freeze_authority_active": active_or_none(report, "freezeAuthority"),
        "creator": report.get("creator") if isinstance(report.get("creator"), str) else None,
        "creator_balance_pct": creator_balance_pct,
        "total_holders": nonnegative_integer_or_none(report.get("totalHolders")),
        "total_market_liquidity": number_or_none(report.get("totalMarketLiquidity")),
        "total_lp_providers": nonnegative_integer_or_none(report.get("totalLPProviders")),
        "graph_insiders": nonnegative_integer_or_none(report.get("graphInsidersDetected")),
        **holders_data,
        "danger_risk_count": (
            sum(risk.get("level") == "danger" for risk in compact_risks)
            if risks_valid else None
        ),
        "warn_risk_count": (
            sum(risk.get("level") == "warn" for risk in compact_risks)
            if risks_valid else None
        ),
        "risks_json": (
            json.dumps(compact_risks, ensure_ascii=False, separators=(",", ":"))
            if risks_valid else None
        ),
        "creator_tokens_count": (
            len(creator_tokens)
            if isinstance(creator_tokens, (list, dict))
            else None
        ),
        "launchpad": (
            launchpad.get("name")
            if isinstance(launchpad, dict)
            and isinstance(launchpad.get("name"), str)
            else None
        ),
    }


def pace_request(last_request_at):
    if last_request_at is not None:
        wait_seconds = REQUEST_INTERVAL_SECONDS - (
            time.monotonic() - last_request_at
        )
        if wait_seconds > 0:
            time.sleep(wait_seconds)
    return time.monotonic()


def _find_gaierror(error):
    """Find the OS resolver error wrapped inside an HTTPX exception."""
    pending = [error]
    seen = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, socket.gaierror):
            return current
        for nested in (getattr(current, "__cause__", None),
                       getattr(current, "__context__", None)):
            if isinstance(nested, BaseException):
                pending.append(nested)
        for argument in getattr(current, "args", ()):
            if isinstance(argument, BaseException):
                pending.append(argument)
    return None


def _dns_error_is_temporary(error):
    temporary_codes = {getattr(socket, "EAI_AGAIN", object())}
    # Windows WSA_TRY_AGAIN; EAI_AGAIN may be platform-specific.
    temporary_codes.add(11002)
    return error.errno in temporary_codes


def _dns_backoff_remaining(now=None):
    with _DNS_BACKOFF_LOCK:
        remaining = _DNS_BACKOFF_UNTIL - (time.monotonic() if now is None else now)
        return max(0.0, remaining)


def _record_dns_failure():
    global _DNS_BACKOFF_FAILURES, _DNS_BACKOFF_UNTIL
    with _DNS_BACKOFF_LOCK:
        _DNS_BACKOFF_FAILURES += 1
        delay = min(
            RUGCHECK_DNS_BACKOFF_BASE_SECONDS * (2 ** (_DNS_BACKOFF_FAILURES - 1)),
            RUGCHECK_DNS_BACKOFF_MAX_SECONDS,
        )
        _DNS_BACKOFF_UNTIL = time.monotonic() + delay
        return delay


def _reset_dns_backoff():
    global _DNS_BACKOFF_FAILURES, _DNS_BACKOFF_UNTIL
    with _DNS_BACKOFF_LOCK:
        _DNS_BACKOFF_FAILURES = 0
        _DNS_BACKOFF_UNTIL = 0.0


def _dns_failure_result(last_request_at, *, attempt, hostname, error=None):
    retry_after = _record_dns_failure()
    dns_errno = error.errno if error is not None else None
    details = {
        "hostname": hostname,
        "attempt": attempt,
        "retry_after_seconds": retry_after,
    }
    if isinstance(dns_errno, int):
        details["dns_errno"] = dns_errno
    category = "dns_resolution_failed"
    error_info = _error_observation(category, exception=error)
    error_info["details"].update(details)
    LOGGER.error(
        "rugcheck_dns_final hostname=%s attempt=%s max_attempts=%s "
        "dns_errno=%s retry_after_seconds=%.3f outcome=unknown_observation",
        hostname, attempt, RUGCHECK_DNS_MAX_ATTEMPTS,
        dns_errno if dns_errno is not None else "unknown", retry_after,
    )
    return (
        0, None, False, 0, last_request_at, None, "not_received", error_info,
    )


def fetch_report(client, mint, last_request_at, *, immediate=False):
    hostname = urlsplit(RUGCHECK_URL).hostname or "unknown"
    cooldown_remaining = _dns_backoff_remaining()
    if cooldown_remaining:
        error_info = _error_observation("dns_unavailable")
        error_info["details"].update({
            "hostname": hostname,
            "attempt": 0,
            "retry_after_seconds": cooldown_remaining,
        })
        LOGGER.warning(
            "rugcheck_dns_final hostname=%s attempt=0 max_attempts=%s "
            "retry_after_seconds=%.3f outcome=deferred_unknown",
            hostname, RUGCHECK_DNS_MAX_ATTEMPTS, cooldown_remaining,
        )
        return (
            0, None, False, 0, last_request_at, None,
            "not_received", error_info,
        )
    rate_limits = 0
    for attempt in range(RUGCHECK_DNS_MAX_ATTEMPTS):
        last_request_at = (
            time.monotonic() if immediate else pace_request(last_request_at)
        )
        try:
            response = client.get(RUGCHECK_URL.format(mint), headers=_request_headers())
            # RugCheck can leave a failed report in its default/cached path
            # while an explicit regeneration returns the report successfully.
            # Attempt one forced refresh only for its specific generation
            # error; other 400s keep their normal handling. The refresh result
            # goes through the same identity, shape, and callout gates below.
            if (
                response.status_code == 400
                and _response_error_message(response) == "unable to generate report"
            ):
                LOGGER.warning(
                    "RugCheck report generation failed; trying one refresh="
                    "true fallback mint=%s",
                    mint,
                )
                last_request_at = (
                    time.monotonic() if immediate
                    else pace_request(last_request_at)
                )
                response = client.get(
                    RUGCHECK_URL.format(mint),
                    params={"refresh": "true"},
                    headers=_request_headers(),
                )
                LOGGER.info(
                    "RugCheck report refresh fallback completed mint=%s status=%s",
                    mint,
                    response.status_code,
                )
            _reset_dns_backoff()
        except Exception as error:
            resolver_error = _find_gaierror(error)
            if resolver_error is not None:
                temporary = _dns_error_is_temporary(resolver_error)
                if temporary and attempt + 1 < RUGCHECK_DNS_MAX_ATTEMPTS:
                    delay = min(
                        RUGCHECK_DNS_RETRY_BASE_SECONDS * (2 ** attempt),
                        RUGCHECK_DNS_RETRY_MAX_SECONDS,
                    )
                    LOGGER.warning(
                        "rugcheck_dns_retry hostname=%s attempt=%s/%s "
                        "dns_errno=%s retry_delay_seconds=%.3f outcome=retrying",
                        hostname, attempt + 1, RUGCHECK_DNS_MAX_ATTEMPTS,
                        resolver_error.errno, delay,
                    )
                    time.sleep(delay)
                    continue
                return _dns_failure_result(
                    last_request_at,
                    attempt=attempt + 1,
                    hostname=hostname,
                    error=resolver_error,
                )
            append_error()
            if isinstance(error, httpx.TimeoutException):
                category = "timeout"
            elif isinstance(error, httpx.ConnectError):
                category = "connection_error"
            elif isinstance(error, httpx.RequestError):
                category = "transport_error"
            else:
                category = "request_exception"
            error_info = _error_observation(category, exception=error)
            return (
                0, None, False, rate_limits, last_request_at, None,
                "not_received", error_info,
            )

        status = response.status_code
        content_type = _response_content_type(response)
        if status == 429:
            rate_limits += 1
            error_info = _error_observation(
                "rate_limited", status=status, content_type=content_type
            )
            return (
                status, None, False, rate_limits, last_request_at, None,
                "not_attempted", error_info,
            )
        if not response.is_success:
            error_info = _error_observation(
                "http_error", status=status, content_type=content_type,
                provider_error=_response_error_message(response),
            )
            LOGGER.warning(
                "RugCheck report HTTP error mint=%s status=%s provider_error=%s",
                mint,
                status,
                error_info["details"].get("provider_error", "unreported"),
            )
            return (
                status, None, False, rate_limits, last_request_at, None,
                "not_attempted", error_info,
            )
        try:
            report = response.json()
        except (ValueError, TypeError) as error:
            error_info = _error_observation(
                "invalid_json", status=status, exception=error,
                content_type=content_type,
            )
            return (
                status, None, False, rate_limits, last_request_at, None,
                "invalid_json", error_info,
            )
        semantic_status, validation = validate_report_identity(report, mint)
        if semantic_status in {"invalid_payload", "incomplete"}:
            error_info = _error_observation(
                "invalid_payload", status=status,
                content_type=content_type,
            )
            error_info["details"].update({
                "semantic_status": semantic_status,
                "validation_reason": validation.get("reason", "")
                if isinstance(validation, dict) else "",
            })
            return (
                status, None, False, rate_limits, last_request_at, report,
                "invalid_payload", error_info,
            )
        if semantic_status not in {"valid", "partial"}:
            error_info = _error_observation(
                "identity_invalid", status=status,
                content_type=content_type,
            )
            error_info["details"].update({
                "semantic_status": semantic_status,
                "validation_reason": validation.get("reason", "")
                if isinstance(validation, dict) else "",
            })
            return (
                status, None, False, rate_limits, last_request_at, report,
                "valid", error_info,
            )
        try:
            values = report_values(report)
        except (ValueError, TypeError, KeyError, ZeroDivisionError) as error:
            error_info = _error_observation(
                "normalization_error", status=status, exception=error,
                content_type=content_type,
            )
            return (
                status, None, False, rate_limits, last_request_at, report,
                "valid", error_info,
            )
        return status, values, True, rate_limits, last_request_at, report, "valid", None
    error_info = _error_observation("rate_limited", status=429)
    return (
        429, None, False, rate_limits, last_request_at, None,
        "not_attempted", error_info,
    )


def _migration_holder_retry(
    status, succeeded, attempt_count, *, report_parse_status=None,
    error_info=None,
):
    """Retry transient or incomplete migration reports with a bounded backoff."""
    if succeeded:
        return False, None
    error_info = error_info if isinstance(error_info, dict) else {}
    category = error_info.get("category")
    retryable = (
        status == 400
        or status == 429
        or status is None
        or isinstance(status, int) and status >= 500
        or category in {"timeout", "connection_error", "transport_error",
                        "request_exception", "dns_resolution_failed",
                        "dns_unavailable", "rate_limited"}
        or report_parse_status in {"invalid_json", "not_received"}
        # RugCheck can return a valid report before holder indexing completes.
        or status == 200 and report_parse_status == "valid"
        and category not in {"identity_invalid", "invalid_payload",
                             "normalization_error"}
    )
    max_attempts = (
        MIGRATION_HTTP_400_MAX_ATTEMPTS if status == 400
        else MIGRATION_REPORT_MAX_ATTEMPTS
    )
    if retryable and attempt_count < max_attempts:
        base = (
            MIGRATION_HTTP_400_RETRY_BASE_SECONDS if status == 400
            else MIGRATION_REPORT_RETRY_BASE_SECONDS
        )
        maximum = (
            MIGRATION_HTTP_400_RETRY_MAX_SECONDS if status == 400
            else MIGRATION_REPORT_RETRY_MAX_SECONDS
        )
        return False, stage_retry_at(
            attempt_count,
            base_seconds=base,
            maximum_seconds=maximum,
        )
    return True, None


def make_check_row(
    candidate, status, values, report=None, report_parse_status=None,
    error_info=None,
):
    now = utc_now()
    snapshot_time = datetime.fromisoformat(
        candidate["ts"].replace("Z", "+00:00")
    )
    source_timestamp_field = None
    source_timestamp_raw = None
    if isinstance(report, dict):
        for field in ("updatedAt", "createdAt"):
            if field in report and report[field] is not None:
                source_timestamp_field = field
                source_timestamp_raw = report[field]
                break
        if source_timestamp_field is None:
            source_timestamp_field = next(
                (field for field in ("updatedAt", "createdAt") if field in report),
                None,
            )
    source_timestamp = (
        source_timestamp_raw if isinstance(source_timestamp_raw, str) else None
    )
    semantic_status, validation = (
        validate_report_identity(report, candidate["mint"])
        if report is not None or report_parse_status == "invalid_payload"
        else ("not_evaluated", {"reason": "no_decoded_report"})
    )
    if values is not None and semantic_status not in {"valid", "partial"}:
        values = None
    parse_status = report_parse_status or (
        "valid" if report is not None else "not_received"
    )
    freshness_status = classify_source_timestamp(
        source_timestamp_raw,
        source_timestamp_field is not None,
        now.isoformat(),
    )
    if freshness_status in {"invalid", "future"}:
        values = None
    error_category, error_details = _persistable_error(error_info)
    snapshot = {
        "mint": candidate["mint"],
        "snapshot_id": candidate["snapshot_id"],
        "checked_at": now.isoformat(),
        "observed_at": now.isoformat(),
        "source_timestamp": source_timestamp,
        "seconds_since_snapshot": max(
            0.0, (now - snapshot_time).total_seconds()
        ),
        "http_status": status,
        "report_parse_status": parse_status,
        "report_semantic_status": semantic_status,
        "report_freshness_status": freshness_status,
        "report_validation_json": json.dumps(
            validation, ensure_ascii=False, separators=(",", ":")
        ),
        "source_timestamp_field": source_timestamp_field,
        "ds_liquidity_usd": candidate["liquidity_usd"],
        "ds_mcap": candidate["mcap"],
        "report_json": (
            json.dumps(report, ensure_ascii=False, separators=(",", ":"))
            if report is not None or report_parse_status == "invalid_payload"
            else None
        ),
        "lp_lock_evidence_json": (
            json.dumps(
                lp_lock_evidence(
                    report,
                    candidate["mint"],
                    source_timestamp_raw,
                    now.isoformat(),
                    candidate.get("known_pool_addresses"),
                    source_timestamp_field is not None,
                    source_timestamp_field,
                    status,
                    parse_status,
                ),
                ensure_ascii=False,
                separators=(",", ":"),
            )
            if parse_status in {"valid", "invalid_payload"}
            else None
        ),
        "authority_evidence_json": (
            json.dumps(
                rugcheck_authority_evidence(
                    report,
                    candidate["mint"],
                    source_timestamp,
                    now.isoformat(),
                ),
                ensure_ascii=False,
                separators=(",", ":"),
            )
            if isinstance(report, dict)
            else None
        ),
        "error_category": error_category,
        "error_details": error_details,
    }
    if values is not None:
        snapshot.update(values)
    else:
        snapshot.update(
            {
                "score": None,
                "score_normalised": None,
                "rugged": None,
                "mint_authority_active": None,
                "freeze_authority_active": None,
                "creator": None,
                "creator_balance_pct": None,
                "total_holders": None,
                "total_market_liquidity": None,
                "total_lp_providers": None,
                "graph_insiders": None,
                "insider_holders_in_top20": None,
                "pool_held_pct": None,
                "top1_nonpool_pct": None,
                "top5_nonpool_pct": None,
                "top10_nonpool_pct": None,
                "danger_risk_count": None,
                "warn_risk_count": None,
                "risks_json": None,
                "creator_tokens_count": None,
                "launchpad": None,
                "top_holders_json": None,
            }
        )
    authority = rugcheck_authority_evidence(
        report, candidate["mint"], source_timestamp, now.isoformat()
    )
    if values is not None and authority.get("parse_status") in {
        "parsed_provider_fields",
        "parsed_provider_fields_with_invalid_value",
        "parsed_provider_fields_with_unknown_value",
    }:
        for field, column in (
            ("mint_authority", "mint_authority_active"),
            ("freeze_authority", "freeze_authority_active"),
        ):
            claim = authority.get(field, {})
            status = claim.get("status") if isinstance(claim, dict) else None
            snapshot[column] = (
                1 if status == "provider_reported_present"
                else 0 if status == "provider_reported_absent"
                else None
            )
    else:
        snapshot["mint_authority_active"] = None
        snapshot["freeze_authority_active"] = None
    return snapshot


def persist_rugcheck_observation(connection, check_row):
    """Atomically persist the RugCheck check and security observation rows."""
    def persist():
        migration_event_id = check_row.get("migration_enrichment_event_id")
        holder_data_available = bool(
            check_row.get("migration_holder_success")
        )
        report_valid = (
            check_row.get("report_semantic_status") in {"valid", "partial"}
            and check_row.get("report_freshness_status") not in {"invalid", "future"}
        )
        if migration_event_id and holder_data_available:
            # Earlier unavailable reports may have occupied this snapshot's
            # unique key. Replace that row only when verified holder data lands.
            connection.execute(
                """DELETE FROM security_observations
                WHERE snapshot_id=? AND mint=?""",
                (check_row["snapshot_id"], check_row["mint"]),
            )
        connection.execute(INSERT_TOKEN_CHECK, check_row)
        connection.execute(INSERT_SECURITY_OBSERVATION, check_row)
        if migration_event_id:
            checked_at = check_row["observed_at"]
            connection.execute(
                """UPDATE migration_enrichment_jobs
                SET holder_first_request_at=COALESCE(
                        holder_first_request_at,?
                    ),
                    holder_status=?,
                    holder_data_received_at=CASE WHEN ?=1
                        THEN COALESCE(holder_data_received_at,?)
                        ELSE holder_data_received_at END,
                    holder_next_attempt_at=?,holder_last_error=?,updated_at=?
                WHERE event_id=?""",
                (
                    check_row["migration_holder_request_started_at"],
                    "complete" if holder_data_available else
                    "failed" if check_row.get(
                        "migration_holder_attempts_exhausted"
                    ) else "pending",
                    int(holder_data_available), checked_at,
                    None if (
                        holder_data_available
                        or check_row.get("migration_holder_attempts_exhausted")
                    ) else
                    check_row["migration_holder_next_attempt_at"],
                    None if holder_data_available else (
                        "RugCheck holder request budget exhausted; security data "
                        "remains unknown."
                        if check_row.get("migration_holder_attempts_exhausted")
                        else check_row.get("error_details")
                        or f"rugcheck_report_{check_row.get('report_parse_status', 'unavailable')}_or_no_holder_count"
                    ),
                    checked_at, migration_event_id,
                ),
            )
            if (
                not holder_data_available
                and check_row.get("migration_holder_attempts_exhausted")
            ):
                failure_reason = (
                    "RugCheck report unavailable or incomplete; no retry scheduled."
                )
                connection.execute(
                    """UPDATE migration_enrichment_jobs
                    SET search_status='failed',search_next_attempt_at=NULL,
                        search_last_error=?,
                        fee_status=CASE WHEN fee_status='pending'
                            THEN 'skipped_rugcheck_unavailable' ELSE fee_status END,
                        fee_next_attempt_at=NULL,
                        dex_status=CASE WHEN dex_status='pending'
                            THEN 'skipped_rugcheck_unavailable' ELSE dex_status END,
                        dex_next_attempt_at=NULL,updated_at=?
                    WHERE event_id=? AND search_status='pending'""",
                    (failure_reason, checked_at, migration_event_id),
                )
                connection.execute(
                    """UPDATE pumpportal_migration_event_inbox
                    SET processing_status='failed_rugcheck_unavailable',
                        processed_at=?,processing_error=?,
                        next_discovery_at=NULL,last_discovery_error=NULL
                    WHERE event_id=?
                      AND processing_status IN ('pending','associated')""",
                    (checked_at, failure_reason, migration_event_id),
                )
            if report_valid:
                enqueue_latest_callout_recheck(
                    connection,
                    check_row["mint"],
                    checked_at,
                    reason="rugcheck_holder_evidence",
                )
                if (
                    holder_data_available
                    and check_row.get("http_status") == 200
                    and check_row.get("report_parse_status") == "valid"
                ):
                    # Wake the waiting migration search after its first
                    # RugCheck request succeeds. This is a queue wake-up, not
                    # another RugCheck request.
                    cursor = connection.execute(
                        """UPDATE migration_enrichment_jobs
                        SET search_next_attempt_at=?,search_last_error=NULL,
                            updated_at=?
                        WHERE event_id=? AND mint=?
                          AND search_status='pending'
                          AND holder_status='complete'
                          AND search_last_error LIKE
                            'RugCheck must pass before Solana Tracker search:%'
                          AND (search_next_attempt_at IS NULL OR
                               datetime(search_next_attempt_at)>datetime(?))""",
                        (
                            checked_at, checked_at, migration_event_id,
                            check_row["mint"], checked_at,
                        ),
                    )
                    if cursor.rowcount:
                        LOGGER.info(
                            "Fresh RugCheck evidence made migration search due "
                            "immediately mint=%s event_id=%s",
                            check_row["mint"], migration_event_id,
                        )

    return run_write_transaction(
        connection,
        "persist_rugcheck_observation",
        persist,
        component="rugcheck",
    )


def pending_count(connection, conditions, minimum_interval_minutes=10):
    return len(
        select_candidates(
            connection, conditions, minimum_interval_minutes
        )
    )


def run_forever():
    conditions = None
    connection = None
    last_request_at = None
    minimum_interval_minutes = load_security_observation_interval()
    try:
        with httpx.Client(timeout=20.0, follow_redirects=False) as client:
            while True:
                pass_started = time.monotonic()
                checked = 0
                failed = 0
                rate_limits = 0
                try:
                    # Refresh each pass so the volume threshold changes at
                    # the configured IST window boundaries without restart.
                    conditions = load_rule()["conditions"]
                    if connection is None:
                        connection = open_database()
                    migration_candidates = select_migration_candidates(
                        connection, utc_now(), MAX_MIGRATIONS_PER_PASS
                    )
                    migration_mints = {
                        candidate["mint"] for candidate in migration_candidates
                    }
                    now_text = utc_now().isoformat()
                    migration_mints = {
                        row[0] for row in connection.execute(
                            """SELECT DISTINCT mint
                            FROM migration_enrichment_jobs
                            WHERE event_id NOT LIKE 'pre:%'"""
                        )
                    }
                    ordinary_candidates = select_candidates(
                        connection, conditions, minimum_interval_minutes
                    )
                    # Keep migration stages event-driven under load: while a
                    # migration is due, spend this pass on it alone, then
                    # reselect immediately so a newly received migration can
                    # jump ahead of older queued work. Ordinary refreshes run
                    # as soon as the migration queue is clear.
                    candidates = migration_candidates or [
                        candidate for candidate in ordinary_candidates
                        if candidate["mint"] not in migration_mints
                    ][:MAX_MINTS_PER_PASS]
                    for candidate in candidates:
                        request_started_at = utc_now().isoformat()
                        migration_event_id = candidate.get(
                            "migration_enrichment_event_id"
                        )
                        if migration_event_id:
                            record_stage_request(
                                connection, candidate["mint"], "holder",
                                request_started_at,
                                event_id=migration_event_id,
                            )
                            try:
                                event_received = datetime.fromisoformat(
                                    candidate["event_received_at"].replace(
                                        "Z", "+00:00"
                                    )
                                )
                                queue_wait_seconds = max(
                                    0.0,
                                    (utc_now() - event_received).total_seconds(),
                                )
                            except (AttributeError, TypeError, ValueError):
                                queue_wait_seconds = None
                            LOGGER.info(
                                "Migration holder request started provider=rugcheck "
                                "mint=%s event_id=%s attempt=%s queue_wait_seconds=%s",
                                candidate["mint"], migration_event_id,
                                int(candidate.get("holder_attempt_count") or 0) + 1,
                                (f"{queue_wait_seconds:.3f}"
                                 if queue_wait_seconds is not None else "unknown"),
                            )
                        (
                            status,
                            values,
                            succeeded,
                            mint_429s,
                            last_request_at,
                            report,
                            report_parse_status,
                            error_info,
                        ) = fetch_report(
                            client, candidate["mint"], last_request_at
                        )
                        rate_limits += mint_429s
                        check_row = None
                        if migration_event_id:
                            attempt_count = int(
                                candidate.get("holder_attempt_count") or 0
                            ) + 1
                            while True:
                                check_row = make_check_row(
                                    candidate,
                                    status,
                                    values,
                                    report,
                                    report_parse_status,
                                    error_info,
                                )
                                check_row["migration_enrichment_event_id"] = (
                                    migration_event_id
                                )
                                check_row[
                                    "migration_holder_request_started_at"
                                ] = request_started_at
                                check_row["migration_holder_success"] = int(
                                    check_row.get("total_holders") is not None
                                    and check_row.get("report_semantic_status")
                                    in {"valid", "partial"}
                                    and check_row.get("report_freshness_status")
                                    not in {"invalid", "future"}
                                )
                                (
                                    attempts_exhausted,
                                    retry_at,
                                ) = _migration_holder_retry(
                                    status,
                                    bool(check_row["migration_holder_success"]),
                                    attempt_count,
                                    report_parse_status=report_parse_status,
                                    error_info=error_info,
                                )
                                check_row[
                                    "migration_holder_attempts_exhausted"
                                ] = int(attempts_exhausted)
                                check_row[
                                    "migration_holder_next_attempt_at"
                                ] = retry_at
                                if attempts_exhausted or not retry_at:
                                    break
                                LOGGER.warning(
                                    "RugCheck migration report unavailable; "
                                    "retrying immediately mint=%s event_id=%s "
                                    "attempt=%s/%s status=%s",
                                    candidate["mint"],
                                    migration_event_id,
                                    attempt_count,
                                    MIGRATION_HTTP_400_MAX_ATTEMPTS,
                                    status,
                                )
                                record_stage_request(
                                    connection,
                                    candidate["mint"],
                                    "holder",
                                    event_id=migration_event_id,
                                )
                                attempt_count += 1
                                request_started_at = utc_now().isoformat()
                                (
                                    status,
                                    values,
                                    succeeded,
                                    mint_429s,
                                    last_request_at,
                                    report,
                                    report_parse_status,
                                    error_info,
                                ) = fetch_report(
                                    client,
                                    candidate["mint"],
                                    None,
                                    immediate=True,
                                )
                                rate_limits += mint_429s
                        else:
                            check_row = make_check_row(
                                candidate,
                                status,
                                values,
                                report,
                                report_parse_status,
                                error_info,
                            )
                        if not succeeded:
                            failed += 1
                        persist_rugcheck_observation(connection, check_row)
                        checked += 1

                    pending = pending_count(
                        connection,
                        conditions,
                        minimum_interval_minutes,
                    )
                    print(
                        f"checked={checked}, failed={failed}, "
                        f"429s={rate_limits}, pending={pending}",
                        flush=True,
                    )
                    remaining = CHECK_INTERVAL_SECONDS - (
                        time.monotonic() - pass_started
                    )
                    if remaining > 0:
                        time.sleep(remaining)
                except KeyboardInterrupt:
                    raise
                except Exception:
                    append_error()
                    print(
                        f"checked={checked}, failed={failed}, "
                        f"429s={rate_limits}, pending=n/a",
                        flush=True,
                    )
                    if connection is not None:
                        try:
                            connection.close()
                        except sqlite3.Error:
                            pass
                        connection = None
                    time.sleep(5)
    except KeyboardInterrupt:
        print("RugCheck logger stopped by Ctrl+C.", flush=True)
    finally:
        if connection is not None:
            connection.close()
