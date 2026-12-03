import json
import logging
import math
import os
import random
import re
import sqlite3
import statistics
import threading
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import urlparse

import httpx

from app.token_filters import (
    MIN_TOTAL_FEES_PAID_SOL,
    ObservedField,
    OverallStatus,
    evaluate_profile,
)
from app.db import (
    DB_PATH,
    connect_runtime as connect_hunter_database,
    coordinate_database_writes,
    initialize_callout_schema,
    run_write_transaction,
    runtime_schema_is_bootstrapped,
)
from app.ml_pipeline import (
    capture_eligible_decision,
    process_ml_pipeline,
)
from app.thesis import (
    MAX_MARKET_EVIDENCE_AGE,
    build_candidate_thesis,
    generate_token_thesis,
)
from app.social_research import (
    SocialAnalysisError,
    _safe_groq_text,
    _get_groq_client,
    configured_groq_api_keys,
    configured_groq_api_key_slot,
    configured_groq_models,
    next_configured_groq_api_key,
)
from app.groq_key_manager import (
    next_eligible_at as groq_next_eligible_at,
    record_failure as record_groq_failure,
)
from app.token_creation import is_solana_public_key
from app.rule_schedule import apply_volume_schedule
from app.frozen_rule_fields import validate_frozen_rule_fields
from app.token_analysis import (
    KOL_NORMAL_CONFIDENCE_MIN_BUYERS,
    METRIC_GROUPS,
    kol_wallet_confidence_band,
    _pairing_context,
    _authority_resolution,
    _solana_tracker_token_profile,
)
from app.x_social_scraper import scrape_x_evidence


ROOT = Path(__file__).resolve().parents[1]
UTC = timezone.utc
SCAN_BATCH_SIZE = 1000
DELIVERY_RETRY_SECONDS = 30
LOGGER = logging.getLogger(__name__)
LEGACY_CALLOUT_OUTCOME_RULE_ID = "price_1_2x_within_120m_v1"
RETIRED_CALLOUT_OUTCOME_RULE_ID = "market_cap_1_2x_within_24h_v2"
CALLOUT_OUTCOME_RULE_ID = "outcome_tracking_disabled_v1"
CALLOUT_OUTCOME_WINDOW_MINUTES = 1440  # retained for historical outcome parsing
CALLOUT_OUTCOME_MAX_GAP_MINUTES = 75
CALLOUT_HIGH_VOLUME_TO_MARKET_CAP_PREFERENCE = 1.7
CALLOUT_FEE_MAX_AGE = timedelta(hours=25)
CALLOUT_SECURITY_MAX_AGE = timedelta(minutes=2)
CALLOUT_SOLANA_TRACKER_MAX_RISK_SCORE = 8.0
INSTANT_VOLUME_CALL_MIN_RATIO = 0.30
INSTANT_VOLUME_CALL_MIN_LIQUIDITY_USD = 12000.0
FINAL_RUGCHECK_RETRY_FLOOR_USD = 6000.0
FINAL_RUGCHECK_RETRY_PASS_USD = 11000.0
FINAL_RUGCHECK_RETRY_DELAY_SECONDS = 15
FINAL_RUGCHECK_CONFIRMATION_MAX_ATTEMPTS = 3
SOLANA_TRACKER_MIN_LIQUIDITY_USD = 11000.0
TEST_ONLY_FINAL_RUGCHECK_RETRY_FLOOR_USD = 6000.0
TEST_ONLY_FINAL_RUGCHECK_RETRY_PASS_USD = 10500.0
TEST_ONLY_SOLANA_TRACKER_MIN_LIQUIDITY_USD = 11000.0
TEST_ONLY_METRIC_SET_LABEL = "TEST ONLY"
FINAL_RUGCHECK_REQUEST_LOCK = threading.Lock()
FINAL_RUGCHECK_LAST_REQUEST_AT = None
CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT = {
    "top1_nonpool_pct": 35.0,
    "top5_nonpool_pct": 65.0,
    "top10_nonpool_pct": 80.0,
}
RESPECTED_RUGCHECK_CREATOR_EXCEPTIONS = frozenset({
    "7ufmve7ZSFCzuNcKRunYrGtyb2Ka1MXzkWwf7jZhVsmL",
    "CoSBdHyBnZA8uAeu3fJn1mByCK3qeX2q6mqUVTsagDDT",
    "RZt69VG7ECgdL2EMGYuQpzSiB1QYGzchz6qv1Yemzq8",
    "BLbAr8VL6akdTtjPPdRAwnSvBRegYjjRuuXQB494FdNW",
})
RECENT_SAME_PAIR_MIN_GAP_SECONDS = 60
RECENT_SAME_PAIR_MAX_GAP_SECONDS = 300
CALLOUT_THESIS_MAX_ATTEMPTS = 2
CALLOUT_THESIS_MAX_RECOVERIES = 1
CALLOUT_THESIS_RETRY_SECONDS = 60
CALLOUT_THESIS_MAX_RETRY_SECONDS = 24 * 60 * 60
CALLOUT_THESIS_LEASE_SECONDS = 120
CALLOUT_THESIS_TIMEOUT_SECONDS = 20.0
CALLOUT_THESIS_ERROR_DETAILS_MAX_CHARS = 6000
CALLOUT_SNAPSHOT_RECHECK_MAX_ATTEMPTS = 2
DEFAULT_MIN_X_POST_VIEWS = 50


def _now():
    return datetime.now(UTC).isoformat()


def _row_value(row, key, default=None):
    keys = row.keys() if hasattr(row, "keys") else row
    return row[key] if key in keys else default


def _json(value):
    return json.dumps(
        value, ensure_ascii=True, separators=(",", ":"), allow_nan=False
    )


def _callout_thesis_error_json(error, diagnostics):
    diagnostic_fields = (
        "error_type", "http_status", "provider_code", "provider_type",
        "provider_message", "stage", "model", "attempt", "retryable",
        "validation_stage", "failure_location", "validation_error",
        "response_excerpt",
        "api_key_slot", "estimated_total_tokens", "limit_tokens",
        "local_failure_type", "finish_reason", "correction_attempt",
        "output_token_limit", "completion_tokens", "token_limit_reached",
        "key_failovers", "quota_scope",
    )
    bounded_diagnostics = {}
    known_stages = {
        "post extraction",
        "token metrics thesis",
        "token metrics thesis validation",
        "provider JSON-mode validation",
        "persisted-analysis narrative generation",
    }
    for field in diagnostic_fields:
        value = diagnostics.get(field)
        if isinstance(value, str):
            if field in {"stage", "validation_stage"} and value in known_stages:
                bounded_diagnostics[field] = value
            else:
                bounded_diagnostics[field] = _safe_groq_text(
                    value,
                    800 if field == "response_excerpt" else
                    300 if field in {"validation_error", "provider_message"} else
                    100,
                )
        elif isinstance(value, (int, float, bool)) or value is None:
            if field in diagnostics:
                bounded_diagnostics[field] = value
    attempted_slots = diagnostics.get("key_slots_attempted")
    if isinstance(attempted_slots, list):
        bounded_diagnostics["key_slots_attempted"] = [
            _safe_groq_text(slot, 40)
            for slot in attempted_slots[:9]
            if isinstance(slot, str)
        ]
    selected_slots = diagnostics.get("key_slots_selected")
    if isinstance(selected_slots, list):
        bounded_diagnostics["key_slots_selected"] = [
            _safe_groq_text(slot, 40)
            for slot in selected_slots[:9]
            if isinstance(slot, str)
        ]
    response_headers = diagnostics.get("response_headers")
    if isinstance(response_headers, dict):
        safe_headers = {}
        for name, value in response_headers.items():
            normalized_name = str(name).lower()
            if (
                normalized_name == "retry-after"
                or normalized_name.startswith(
                    ("ratelimit-", "x-ratelimit-")
                )
            ):
                safe_headers[normalized_name] = _safe_groq_text(value, 100)
        if safe_headers:
            bounded_diagnostics["response_headers"] = safe_headers
    failover_events = diagnostics.get("key_failover_events")
    if isinstance(failover_events, list):
        bounded_diagnostics["key_failover_events"] = [
            {
                field: (
                    {
                        str(name).lower(): _safe_groq_text(value, 100)
                        for name, value in event[field].items()
                        if (
                            str(name).lower() == "retry-after"
                            or str(name).lower().startswith(
                                ("ratelimit-", "x-ratelimit-")
                            )
                        )
                    }
                    if field == "response_headers"
                    and isinstance(event.get(field), dict)
                    else _safe_groq_text(event[field], 200)
                    if isinstance(event.get(field), str)
                    else event.get(field)
                )
                for field in (
                    "from_key_slot", "to_key_slot", "http_status",
                    "error_type", "provider_code", "provider_type",
                    "provider_message", "response_headers",
                )
                if field in event
            }
            for event in failover_events[-3:]
            if isinstance(event, dict)
        ]

    payload = {
        "error_type": type(error).__name__[:80],
        "message": _safe_groq_text(error, 500),
        "diagnostics": bounded_diagnostics,
    }
    serialized = json.dumps(
        payload, ensure_ascii=True, sort_keys=True, separators=(",", ":")
    )
    if len(serialized) > CALLOUT_THESIS_ERROR_DETAILS_MAX_CHARS:
        payload["message"] = _safe_groq_text(error, 250)
        payload["diagnostics"].pop("provider_message", None)
        payload["diagnostics"].pop("model", None)
        serialized = json.dumps(
            payload, ensure_ascii=True, sort_keys=True, separators=(",", ":")
        )
    if len(serialized) > CALLOUT_THESIS_ERROR_DETAILS_MAX_CHARS:
        payload = {
            "error_type": type(error).__name__[:80],
            "message": "Error details exceeded the storage limit.",
            "diagnostics": {},
        }
        serialized = json.dumps(
            payload, ensure_ascii=True, sort_keys=True, separators=(",", ":")
        )
    return serialized


def _number(value):
    if not _finite_numeric(value):
        return None
    return float(value)


def _finite_numeric(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def _retry_delay_from_diagnostics(diagnostics, attempt):
    status = diagnostics.get("http_status")
    error_type = diagnostics.get("error_type")
    provider_code = diagnostics.get("provider_code")
    if (
        provider_code == "json_validate_failed"
        or diagnostics.get("local_failure_type") == "output_validation"
        or error_type == "JSONDecodeError"
    ):
        return CALLOUT_THESIS_RETRY_SECONDS
    if (
        error_type == "request_budget_exceeded"
        or isinstance(status, int) and status < 500 and status != 429
           and not (status == 401 and diagnostics.get("key_specific_retryable"))
        or diagnostics.get("retryable") is False
    ):
        return None

    headers = diagnostics.get("response_headers")
    headers = headers if isinstance(headers, dict) else {}
    authoritative_delay = None
    for name in (
        "retry-after", "x-ratelimit-reset-tokens",
        "x-ratelimit-reset-requests",
    ):
        value = headers.get(name)
        if not isinstance(value, str) or not value.strip():
            continue
        value = value.strip()
        try:
            authoritative_delay = max(0, math.ceil(float(value)))
        except ValueError:
            try:
                retry_at = parsedate_to_datetime(value)
            except (TypeError, ValueError, OverflowError):
                retry_at = None
            if retry_at is not None and retry_at.tzinfo is not None:
                authoritative_delay = max(
                    0,
                    math.ceil(
                        (retry_at.astimezone(UTC)
                         - datetime.now(UTC)).total_seconds()
                    ),
                )
            else:
                parts = re.findall(
                    r"(\d+(?:\.\d+)?)\s*([hms])", value.casefold()
                )
                if parts:
                    scale = {"h": 3600, "m": 60, "s": 1}
                    authoritative_delay = math.ceil(
                        sum(float(amount) * scale[unit] for amount, unit in parts)
                    )
        if authoritative_delay is not None:
            break
    if authoritative_delay is not None:
        return min(
            CALLOUT_THESIS_MAX_RETRY_SECONDS,
            max(1, authoritative_delay),
        )

    if status == 429 or diagnostics.get("retryable") is True:
        base_delay = min(
            CALLOUT_THESIS_MAX_RETRY_SECONDS,
            CALLOUT_THESIS_RETRY_SECONDS * (2 ** min(attempt - 1, 10)),
        )
        return max(
            1,
            min(
                CALLOUT_THESIS_MAX_RETRY_SECONDS,
                round(base_delay * random.uniform(0.8, 1.2)),
            ),
        )
    return CALLOUT_THESIS_RETRY_SECONDS


def _decoded_json(value):
    if not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return None


def _json_safe(value):
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, dict):
        return {
            str(key): _json_safe(item)
            for key, item in value.items()
        }
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    if value is None or isinstance(value, (str, int, bool)):
        return value
    return None


def _load_callout_outcome_config():
    return {
        "rule_id": CALLOUT_OUTCOME_RULE_ID,
        "tracking": False,
    }


def _load_callout_timing_config():
    path = ROOT / "config" / "collection.json"
    with path.open(encoding="utf-8") as source:
        config = json.load(source).get("callout_timing", {})
    if not isinstance(config, dict):
        raise ValueError("collection.json callout_timing must be an object")
    return config


def _pre_dispatch_timing_assessment(
    snapshot, metrics, config=None, now=None, same_pair_recent=None,
):
    """Check market-data freshness and configured pool-age timing only."""
    config = config or _load_callout_timing_config()
    if not config.get("enabled", True):
        return {"status": "pass", "reason": "timing_gate_disabled"}
    snapshot_time = _profile_time(snapshot.get("ts"))
    source_time = _market_source_time(snapshot.get("market_source_ts"))
    if snapshot_time is None or source_time is None or source_time > snapshot_time:
        return {"status": "unknown", "reason": "market_timestamp_missing_or_future"}
    max_age = _number(config.get("max_market_data_age_seconds"))
    if max_age is None or max_age < 0:
        return {"status": "unknown", "reason": "invalid_freshness_configuration"}
    if (snapshot_time - source_time).total_seconds() > max_age:
        return {"status": "unknown", "reason": "market_data_stale"}
    minimum_pool_age_seconds = _number(
        config.get("minimum_pool_age_seconds", 0)
    )
    pool_age_minutes = _number(metrics.get("pool_age_minutes"))
    if minimum_pool_age_seconds is not None and minimum_pool_age_seconds > 0:
        if pool_age_minutes is not None and pool_age_minutes * 60 < minimum_pool_age_seconds:
            return {
                "status": "defer",
                "reason": "pool_age_confirmation_pending",
                "pool_age_seconds": round(pool_age_minutes * 60, 1),
                "minimum_pool_age_seconds": minimum_pool_age_seconds,
            }
    return {
        "status": "pass",
        "reason": "momentum_filter_removed",
        "momentum_status": "not_used_for_eligibility",
    }


def _resolve_legacy_callout_outcome(callout, observations, now, config):
    entry_time = _profile_time(
        callout.get("discord_sent_at") or callout["callout_ts"]
    )
    entry_price = _number(callout["entry_price"])
    if (
        entry_time is None
        or entry_price is None
        or entry_price <= 0
        or not isinstance(config, dict)
        or config.get("rule_id") != LEGACY_CALLOUT_OUTCOME_RULE_ID
    ):
        return "insufficient_coverage", None, now.isoformat()
    config = {
        key: _number(config.get(key))
        for key in ("target_multiple", "window_minutes", "max_gap_minutes")
    }
    if (
        any(value is None for value in config.values())
        or
        config["target_multiple"] <= 1
        or config["window_minutes"] <= 0
        or config["max_gap_minutes"] <= 0
    ):
        return "insufficient_coverage", None, now.isoformat()

    window_end = entry_time + timedelta(minutes=config["window_minutes"])
    max_gap = timedelta(minutes=config["max_gap_minutes"])
    target_price = entry_price * config["target_multiple"]
    previous_time = entry_time
    last_price = None
    last_time = None

    valid_observations = []
    for observation in observations:
        if observation["found"] != 1 or observation["pair_address"] != callout["pair_address"]:
            continue
        observed_time = _profile_time(observation["ts"])
        price = _number(observation["price_usd"])
        if (
            observation["id"] <= callout["snapshot_id"]
            or observed_time is None
            or observed_time < entry_time
            or observed_time > now
            or price is None
            or price <= 0
        ):
            continue
        valid_observations.append((observed_time, observation["id"], price))
    valid_observations.sort()

    for observed_time, _, price in valid_observations:
        if observed_time > window_end:
            break
        if observed_time - previous_time > max_gap:
            return "insufficient_coverage", None, observed_time.isoformat()
        if price >= target_price:
            return (
                "win",
                (price / entry_price - 1) * 100,
                observed_time.isoformat(),
            )
        previous_time = observed_time
        last_time = observed_time
        last_price = price

    if now < window_end:
        return "pending", None, None
    if (
        last_time is None
        or last_price is None
        or window_end - last_time > max_gap
    ):
        return "insufficient_coverage", None, now.isoformat()
    return (
        "loss",
        (last_price / entry_price - 1) * 100,
        window_end.isoformat(),
    )


def _resolve_24h_callout_outcome(callout, observations, now, config):
    entry_time = _profile_time(callout["callout_ts"])
    entry_market_cap = _number(callout["entry_mcap"])
    target_multiple = _number(config.get("target_multiple"))
    window_minutes = _number(config.get("window_minutes"))
    max_gap_minutes = _number(config.get("max_gap_minutes"))
    if (
        entry_time is None
        or entry_market_cap is None
        or entry_market_cap <= 0
        or target_multiple is None
        or target_multiple <= 1
        or window_minutes != CALLOUT_OUTCOME_WINDOW_MINUTES
        or max_gap_minutes is None
        or max_gap_minutes <= 0
    ):
        return "insufficient_coverage", None, now.isoformat()

    window_end = entry_time + timedelta(minutes=window_minutes)
    # Outcome watches sample hourly to limit API usage. Enforce the current
    # bounded cadence even when older records store a shorter gap threshold.
    max_gap = timedelta(minutes=max(
        max_gap_minutes, CALLOUT_OUTCOME_MAX_GAP_MINUTES
    ))
    previous_time = entry_time
    peak_market_cap = None
    last_time = None
    has_coverage_gap = False
    valid_observations = []
    for observation in observations:
        if (
            observation["found"] != 1
            or observation["pair_address"] != callout["pair_address"]
        ):
            continue
        observed_time = _profile_time(observation["ts"])
        market_cap = _number(observation["market_cap_usd"])
        if (
            observation["id"] <= callout["snapshot_id"]
            or observed_time is None
            or observed_time < entry_time
            or observed_time > now
            or market_cap is None
            or market_cap <= 0
        ):
            continue
        valid_observations.append(
            (observed_time, observation["id"], market_cap)
        )
    valid_observations.sort()

    for observed_time, _, market_cap in valid_observations:
        if observed_time > window_end:
            break
        if observed_time - previous_time > max_gap:
            has_coverage_gap = True
        if market_cap >= entry_market_cap * target_multiple:
            return (
                "win",
                (market_cap / entry_market_cap - 1) * 100,
                observed_time.isoformat(),
            )
        peak_market_cap = (
            market_cap if peak_market_cap is None
            else max(peak_market_cap, market_cap)
        )
        previous_time = observed_time
        last_time = observed_time

    if now < window_end:
        return "pending", None, None
    if (
        last_time is None
        or peak_market_cap is None
        or has_coverage_gap
        or window_end - last_time > max_gap
    ):
        return "insufficient_coverage", None, now.isoformat()

    outcome_return_pct = (peak_market_cap / entry_market_cap - 1) * 100
    outcome = (
        "win"
        if peak_market_cap >= entry_market_cap * target_multiple
        else "loss"
    )
    return outcome, outcome_return_pct, window_end.isoformat()


def _resolve_callout_outcome(callout, observations, now):
    try:
        config = json.loads(callout["outcome_config_json"])
    except (TypeError, json.JSONDecodeError):
        config = None
    if not isinstance(config, dict):
        return "insufficient_coverage", None, now.isoformat()
    rule_id = config.get("rule_id")
    if rule_id == LEGACY_CALLOUT_OUTCOME_RULE_ID:
        return _resolve_legacy_callout_outcome(
            callout, observations, now, config
        )
    if rule_id in {CALLOUT_OUTCOME_RULE_ID, RETIRED_CALLOUT_OUTCOME_RULE_ID}:
        return "not_tracked", None, now.isoformat()
    return "insufficient_coverage", None, now.isoformat()


def _metric_observations(metrics, coverage):
    groups = {}
    group_coverage = coverage.get("groups", {})
    for group_name, fields in METRIC_GROUPS.items():
        observed = {}
        missing = []
        for field in fields:
            if field == "mcap":
                continue
            value = metrics.get(field)
            if value is None:
                missing.append(field)
            else:
                observed[field] = value
        group_state = group_coverage.get(group_name, {})
        groups[group_name] = {
            "status": group_state.get("status", "unknown"),
            "observed": observed,
            "missing_fields": missing,
        }
    return {
        "groups": groups,
        "excluded_legacy_aliases": {
            "mcap": "Alias of market_cap_usd; not an independent measurement."
        },
    }


def _eligibility_decision_table(metric_set):
    if metric_set == "main":
        return "callout_eligibility_decisions"
    if metric_set == "test_only":
        return "test_only_callout_eligibility_decisions"
    raise ValueError(f"Unknown callout metric set: {metric_set!r}")


def _read_eligibility_checks(connection, snapshot_id, metric_set):
    row = connection.execute(
        f"SELECT checks_json FROM {_eligibility_decision_table(metric_set)} "
        "WHERE snapshot_id=?",
        (snapshot_id,),
    ).fetchone()
    checks = _decoded_json(row["checks_json"]) if row is not None else {}
    return checks if isinstance(checks, dict) else {}


def _read_rule(metric_set="main"):
    filename = (
        "frozen_rule_b.json"
        if metric_set == "main"
        else "frozen_rule_test_only.json"
        if metric_set == "test_only"
        else None
    )
    if filename is None:
        raise ValueError(f"Unknown callout metric set: {metric_set!r}")
    path = ROOT / "config" / filename
    with path.open(encoding="utf-8") as source:
        rule = json.load(source)
    if rule.get("group") != "pool" or not isinstance(
        rule.get("conditions"), list
    ):
        raise ValueError("frozen_rule_b.json must describe a pool rule.")
    validate_frozen_rule_fields(rule)
    return apply_volume_schedule(rule)


def _rule_values(snapshot):
    market_data_as_of = _market_data_is_as_of(snapshot)
    source_time = _market_source_time(snapshot.get("market_source_ts"))
    snapshot_time = _profile_time(snapshot.get("ts"))
    if (
        source_time is None
        or snapshot_time is None
        or snapshot_time - source_time > MAX_MARKET_EVIDENCE_AGE
    ):
        market_data_as_of = False
    raw_market_pair = _decoded_json(snapshot.get("raw_json"))
    raw_market_pair = (
        raw_market_pair if isinstance(raw_market_pair, dict) else {}
    )
    # Solana Tracker may still supply the market snapshot, but its change
    # percentages are never used for these gates. Only DexScreener's exact-pool
    # values qualify on Solana Tracker sourced snapshots.
    market_price_change_valid = (
        snapshot.get("market_source") != "solana_tracker"
        or raw_market_pair.get("_hunter_price_change_source")
        == "dexscreener_exact_pool_price_change"
    )
    buys = snapshot.get("buys_h24")
    sells = snapshot.get("sells_h24")
    valid_buys = (
        isinstance(buys, int) and not isinstance(buys, bool) and buys >= 0
    )
    valid_sells = (
        isinstance(sells, int) and not isinstance(sells, bool) and sells >= 0
    )
    total = (
        buys + sells
        if valid_buys and valid_sells
        else None
    )
    created_ms = (
        _number(snapshot.get("pair_created_at_ms"))
        if market_data_as_of else None
    )
    age_minutes = None
    seen = _profile_time(snapshot.get("ts"))
    if (
        created_ms is not None
        and created_ms >= 0
        and seen is not None
        and created_ms <= seen.timestamp() * 1000
    ):
        age_minutes = (seen.timestamp() * 1000 - created_ms) / 60000
    market_cap = (
        _number(snapshot.get("market_cap_usd"))
        if market_data_as_of else None
    )
    volume_h24 = (
        _number(snapshot.get("volume_h24_usd"))
        if market_data_as_of else None
    )
    liquidity = (
        _number(snapshot.get("liquidity_usd"))
        if market_data_as_of else None
    )
    if not market_data_as_of:
        valid_buys = valid_sells = False
        total = None
    liquidity_to_mcap = (
        liquidity / market_cap
        if liquidity is not None
        and market_cap is not None
        and market_cap > 0
        else None
    )
    return {
        "liquidity_usd": liquidity,
        "buy_ratio_h24": buys / total if total else None,
        "buys_h24": buys if valid_buys else None,
        "txns_h24": total,
        "liquidity_to_mcap": liquidity_to_mcap,
        "volume_to_market_cap_h24": (
            volume_h24 / market_cap
            if volume_h24 is not None
            and market_cap is not None
            and market_cap > 0
            else None
        ),
        "volume_h24_usd": volume_h24,
        # These values are exact-pool rolling candle-close-to-current-price
        # changes; no provider-reported or 24h change drives the gate.
        "price_change_m5_pct": (
            _number(snapshot.get("price_change_m5_pct"))
            if market_data_as_of and market_price_change_valid else None
        ),
        "price_change_h1_pct": (
            _number(snapshot.get("price_change_h1_pct"))
            if market_data_as_of and market_price_change_valid else None
        ),
        "price_return_m1_pct": (
            _number(snapshot.get("price_return_m1_pct"))
            if market_data_as_of else None
        ),
        "age_minutes": age_minutes,
    }


def _matches_rule(rule, values):
    for condition in rule.get("conditions", []):
        field = condition.get("field")
        operator = condition.get("op")
        expected = condition.get("value")
        actual = values.get(field)
        if (
            not _finite_numeric(actual)
            or not _finite_numeric(expected)
        ):
            return False
        if operator == ">=":
            passed = actual >= expected
        elif operator == "<=":
            passed = actual <= expected
        elif operator == ">":
            passed = actual > expected
        elif operator == "<":
            passed = actual < expected
        elif operator == "==":
            passed = actual == expected
        else:
            raise ValueError(f"Unsupported configured filter operator: {operator!r}")
        if not passed:
            return False
    return True


def _mandatory_rule_checks(rule, values):
    checks = {}
    for condition in rule.get("conditions", []):
        field = condition.get("field")
        operator = condition.get("op")
        expected = condition.get("value")
        actual = values.get(field)
        if not _finite_numeric(actual):
            rolling_price_change = field in {
                "price_change_m5_pct", "price_change_h1_pct",
            }
            if rolling_price_change:
                checks[field] = {
                    "status": "NOT_CONFIGURED",
                    "observed_value": None,
                    "required": {"operator": operator, "value": expected},
                    "reason": "price_change_unavailable_callout_allowed",
                }
                continue
            reason = (
                "liquidity_missing" if field == "liquidity_usd"
                else "buy_ratio_missing_or_stale"
                if field == "buy_ratio_h24" else f"{field}_missing_or_stale"
            )
            checks[field] = {
                "status": (
                    "UNSUPPORTED"
                ),
                "observed_value": actual,
                "required": {"operator": operator, "value": expected},
                "reason": reason,
            }
            continue
        passed = _matches_rule(
            {"conditions": [condition]}, {field: actual}
        )
        if not passed:
            if field == "liquidity_usd":
                reason = "liquidity_below_minimum"
            elif field == "buy_ratio_h24":
                reason = "buy_ratio_below_minimum"
            elif operator in {"<=", "<"}:
                reason = f"{field}_above_maximum"
            else:
                reason = f"{field}_below_minimum"
        else:
            reason = "configured_threshold_satisfied"
        checks[field] = {
            "status": "PASS" if passed else "FAIL",
            "observed_value": actual,
            "required": {"operator": operator, "value": expected},
            "reason": reason,
        }
    return checks


def _effective_eligibility_check_status(check):
    status = check.get("status")
    if (
        status == "UNKNOWN"
        and check.get("unknown_age_policy") == "allow_callout"
    ):
        return "PASS"
    return status


def _explicit_eligibility_failures(checks):
    failures = []
    for name, item in checks.items():
        if not isinstance(item, dict):
            continue
        if item.get("status") == "FAIL":
            failures.append(name)
        criteria = item.get("criteria")
        if isinstance(criteria, dict):
            failures.extend(
                f"{name}.{criterion_name}"
                for criterion_name, criterion in criteria.items()
                if isinstance(criterion, dict)
                and criterion.get("status") == "FAIL"
            )
    return failures


def _discard_failed_migration(connection, snapshot, stage, checks):
    if (
        stage != "post-migration"
    ):
        return
    pairing = checks.get("exact_mint_pairing")
    if not isinstance(pairing, dict) or pairing.get("status") != "PASS":
        return
    mint = snapshot.get("mint")
    signature = snapshot.get("lifecycle_migration_signature")
    failures = _explicit_eligibility_failures(checks)
    if (
        not isinstance(mint, str)
        or not isinstance(signature, str)
        or not signature
        or not failures
    ):
        return
    event = connection.execute(
        """SELECT pp.event_id
        FROM pumpportal_migration_event_inbox pp
        JOIN migration_enrichment_jobs j ON j.event_id=pp.event_id
        WHERE pp.mint=? AND pp.signature=?
          AND pp.processing_status IN ('pending','associated')
          AND j.callout_delivered_at IS NULL
        ORDER BY datetime(pp.received_at) DESC,pp.event_id DESC LIMIT 1""",
        (mint, signature),
    ).fetchone()
    if event is None:
        return
    event_id = event[0]
    timestamp = _now()
    reason = "Eligibility failed: " + ", ".join(failures)
    connection.execute(
        """UPDATE migration_enrichment_jobs
        SET search_status=CASE WHEN search_status='pending'
                THEN 'rejected' ELSE search_status END,
            search_next_attempt_at=CASE WHEN search_status='pending'
                THEN NULL ELSE search_next_attempt_at END,
            search_last_error=CASE WHEN search_status='pending'
                THEN ? ELSE search_last_error END,
            fee_status=CASE WHEN fee_status='pending'
                THEN 'skipped_eligibility' ELSE fee_status END,
            fee_next_attempt_at=CASE WHEN fee_status='pending'
                THEN NULL ELSE fee_next_attempt_at END,
            dex_status=CASE WHEN dex_status='pending'
                THEN 'skipped_eligibility' ELSE dex_status END,
            dex_next_attempt_at=CASE WHEN dex_status='pending'
                THEN NULL ELSE dex_next_attempt_at END,
            holder_status=CASE WHEN holder_status='pending'
                THEN 'skipped_eligibility' ELSE holder_status END,
            holder_next_attempt_at=CASE WHEN holder_status='pending'
                THEN NULL ELSE holder_next_attempt_at END,
            updated_at=?
        WHERE event_id=? AND callout_delivered_at IS NULL""",
        (reason[:500], timestamp, event_id),
    )
    connection.execute(
        """UPDATE pumpportal_migration_event_inbox
        SET processing_status='rejected_eligibility',
            processed_at=?,processing_error=?,next_discovery_at=NULL,
            last_discovery_error=NULL
        WHERE event_id=? AND processing_status IN ('pending','associated')""",
        (timestamp, reason[:500], event_id),
    )


def _persist_eligibility_decision(
    connection, snapshot, stage, checks, *, decision_status=None,
    metric_set="main",
):
    if connection is None or snapshot.get("id") is None:
        return
    flattened_statuses = []
    for item in checks.values():
        if not isinstance(item, dict):
            continue
        status = _effective_eligibility_check_status(item)
        if status is not None:
            flattened_statuses.append(status)
        criteria = item.get("criteria")
        if isinstance(criteria, dict):
            flattened_statuses.extend(
                criterion.get("status")
                for criterion in criteria.values()
                if isinstance(criterion, dict)
            )

    status = decision_status or (
        "ELIGIBLE"
        if all(
            value in {
                "PASS", "NOT_CONFIGURED", "NOT_APPLICABLE", "ELIGIBLE"
            }
            for value in flattened_statuses
        )
        else "INELIGIBLE"
    )
    decision_table = _eligibility_decision_table(metric_set)

    def persist():
        evaluated_at = _now()
        connection.execute(
            f"""INSERT INTO {decision_table}
            (snapshot_id,mint,stage,decision_status,checks_json,evaluated_at)
            VALUES (?,?,?,?,?,?)
            ON CONFLICT(snapshot_id) DO UPDATE SET
                mint=excluded.mint,stage=excluded.stage,
                decision_status=excluded.decision_status,
                checks_json=excluded.checks_json,
                evaluated_at=excluded.evaluated_at""",
            (
                snapshot["id"], snapshot.get("mint") or "", stage, status,
                _json(checks), evaluated_at,
            ),
        )
        if metric_set != "main":
            return
        _discard_failed_migration(connection, snapshot, stage, checks)
        enrichment_event_id = snapshot.get("lifecycle_migration_signature")
        if isinstance(enrichment_event_id, str) and enrichment_event_id:
            connection.execute(
                """UPDATE migration_enrichment_jobs
                SET eligibility_evaluated_at=?,
                    eligibility_evaluation_count=eligibility_evaluation_count+1,
                    updated_at=?
                WHERE event_id=? AND mint=?""",
                (
                    evaluated_at, evaluated_at, enrichment_event_id,
                    snapshot.get("mint") or "",
                ),
            )
        profile_check = checks.get("profile", {})
        frozen_check = checks.get("frozen_rule", {})
        rugcheck_check = checks.get("rug_risk_gate", {})
        def required_check_passed(name):
            item = checks.get(name)
            return isinstance(item, dict) and item.get("status") == "PASS"

        needs_fresh_rugcheck = (
            stage == "post-migration"
            and isinstance(profile_check, dict)
            and profile_check.get("status") == "ELIGIBLE"
            and checks.get("hard_market_cap_minimum", {}).get("status")
            in {"PASS", "NOT_CONFIGURED"}
            and isinstance(frozen_check, dict)
            and frozen_check.get("status") == "PASS"
            and isinstance(rugcheck_check, dict)
            and rugcheck_check.get("status") == "UNSUPPORTED"
            and rugcheck_check.get("reason") in {
                "no_exact_mint_rugcheck_observation_as_of_decision",
                "rugcheck_observation_invalid_or_stale",
                "holder_concentration_coverage_incomplete",
                "rugcheck_risk_evidence_missing_or_malformed",
                "rugcheck_risk_severity_missing_or_unrecognized",
                "rugcheck_risk_counts_do_not_match_risk_list",
            }
        )
        if needs_fresh_rugcheck and isinstance(
            enrichment_event_id, str
        ) and enrichment_event_id:
            connection.execute(
                """UPDATE migration_enrichment_jobs
                SET holder_status='pending',holder_next_attempt_at=?,
                    holder_last_error='fresh_rugcheck_required_for_eligibility',
                    updated_at=?
                WHERE event_id=? AND mint=?
                  AND (holder_status='complete' OR
                       (holder_status='pending' AND
                        (holder_next_attempt_at IS NULL OR
                         datetime(holder_next_attempt_at)<=datetime(?))))""",
                (
                    evaluated_at, evaluated_at, enrichment_event_id,
                    snapshot.get("mint") or "", evaluated_at,
                ),
            )

    run_write_transaction(
        connection,
        "persist_callout_eligibility_decision",
        persist,
        component="callout_scan",
    )


def _persist_callout_dispatch_outcome(
    connection, snapshot_id, outcome, reason, *, details=None
):
    def persist():
        row = connection.execute(
            """SELECT checks_json FROM callout_eligibility_decisions
            WHERE snapshot_id=?""",
            (snapshot_id,),
        ).fetchone()
        if row is None:
            LOGGER.warning(
                "Cannot persist callout dispatch outcome without an eligibility "
                "record (snapshot_id=%s outcome=%s).",
                snapshot_id,
                outcome,
            )
            return
        checks = _decoded_json(row["checks_json"])
        if not isinstance(checks, dict):
            checks = {}
        checks["callout_dispatch"] = {
            "outcome": outcome,
            "reason": reason,
            "observed_at": _now(),
            "details": details if isinstance(details, dict) else {},
        }
        connection.execute(
            """UPDATE callout_eligibility_decisions
            SET checks_json=?,evaluated_at=? WHERE snapshot_id=?""",
            (_json(checks), _now(), snapshot_id),
        )

    return run_write_transaction(
        connection,
        "persist_callout_dispatch_outcome",
        persist,
        component="callout_scan",
    )


def _delete_callout_snapshot_recheck(
    connection, snapshot_id, *, expected_created_at=None,
):
    """Delete only the recheck version this scan actually processed."""
    if expected_created_at is None:
        return None
    return run_write_transaction(
        connection,
        "delete_callout_snapshot_recheck",
        lambda: connection.execute(
            """DELETE FROM callout_snapshot_rechecks
            WHERE snapshot_id=? AND created_at=?""",
            (snapshot_id, expected_created_at),
        ),
        component="callout_scan",
    )


def _schedule_callout_snapshot_recheck(
    connection, snapshot_id, mint, next_attempt_at, *, reason,
):
    """Revisit a callout snapshot after its requested market observation."""
    created_at = _now()
    connection.execute(
        """INSERT INTO callout_snapshot_rechecks
        (snapshot_id,mint,reason,created_at,attempts,next_attempt_at,last_error)
        VALUES (?,?,?,?,0,?,NULL)
        ON CONFLICT(snapshot_id) DO UPDATE SET
            mint=excluded.mint,reason=excluded.reason,
            created_at=excluded.created_at,attempts=0,
            next_attempt_at=excluded.next_attempt_at,last_error=NULL""",
        (
            snapshot_id, mint, reason[:100], created_at,
            next_attempt_at,
        ),
    )


def _queue_timing_recheck_for_same_pair_observation(
    connection, snapshot, observed_at,
):
    """Wake the pending Solana Tracker callout after exact-pair DEX evidence."""
    if (
        snapshot.get("market_source") != "dexscreener"
        or snapshot.get("market_data_status") != "complete"
        or snapshot.get("pairing_status") != "verified_exact_mint"
        or not isinstance(snapshot.get("pair_address"), str)
        or not snapshot["pair_address"]
        or not isinstance(snapshot.get("mint"), str)
    ):
        return False
    base = connection.execute(
        """SELECT s.id,s.market_source_ts
        FROM snapshots s
        JOIN callout_eligibility_decisions d ON d.snapshot_id=s.id
        WHERE s.mint=? AND s.pair_address=? AND s.found=1
          AND s.market_source='solana_tracker'
          AND s.market_data_status='complete'
          AND s.pairing_status='verified_exact_mint'
          AND d.decision_status='ELIGIBLE'
          AND EXISTS (
              SELECT 1 FROM callout_timing_holds h WHERE h.mint=s.mint
          )
          AND NOT EXISTS (
              SELECT 1 FROM automatic_callouts c
              WHERE c.mint=s.mint AND c.stage='post-migration'
          )
        ORDER BY datetime(s.ts) DESC,s.id DESC LIMIT 1""",
        (snapshot["mint"], snapshot["pair_address"]),
    ).fetchone()
    if base is None:
        return False
    base_source_time = _market_source_time(base["market_source_ts"])
    current_source_time = _market_source_time(
        snapshot.get("market_source_ts")
    )
    observed_time = _profile_time(observed_at)
    market_data_max_age = _number(
        _load_callout_timing_config().get(
            "max_market_data_age_seconds", 180
        )
    )
    if market_data_max_age is None or market_data_max_age < 0:
        market_data_max_age = 180
    if (
        base_source_time is None or current_source_time is None
        or observed_time is None
        or current_source_time <= base_source_time
        or (observed_time - current_source_time).total_seconds()
        > market_data_max_age
    ):
        return False
    _schedule_callout_snapshot_recheck(
        connection,
        base["id"],
        snapshot["mint"],
        observed_time.isoformat(),
        reason="same_pair_confirmation_observation",
    )
    return True


def _persist_callout_timing_hold(
    connection, mint, observed_at, now, interval_seconds, reason
):
    next_observation_at = (
        observed_at + timedelta(seconds=interval_seconds)
    ).isoformat()
    connection.execute(
        """INSERT INTO callout_timing_holds
        (mint,first_deferred_at,last_deferred_at,next_observation_at,reason)
        VALUES (?,?,?,?,?)
        ON CONFLICT(mint) DO UPDATE SET
            last_deferred_at=excluded.last_deferred_at,
            next_observation_at=excluded.next_observation_at,
            reason=excluded.reason""",
        (
            mint,
            now.isoformat(),
            now.isoformat(),
            next_observation_at,
            reason,
        ),
    )
    return next_observation_at


def _stage(snapshot):
    status = snapshot.get("lifecycle_status")
    source = snapshot.get("lifecycle_source")
    mint = snapshot.get("mint")
    lifecycle_mint = snapshot.get("lifecycle_mint")
    if lifecycle_mint is not None and lifecycle_mint != mint:
        return None
    observed_at = _profile_time(snapshot.get("lifecycle_observed_at"))
    snapshot_time = _profile_time(snapshot.get("ts"))
    if (
        observed_at is None
        or snapshot_time is None
        or observed_at > snapshot_time
        or snapshot.get("lifecycle_launchpad") != "pump.fun"
        or status != "MIGRATED_CONFIRMED"
        or source != "pumpportal"
    ):
        return None
    try:
        evidence = json.loads(snapshot.get("lifecycle_evidence_json") or "{}")
    except (TypeError, json.JSONDecodeError):
        return None
    verified, _ = _verified_migration_evidence(snapshot, evidence)
    return "post-migration" if verified else None


def _verified_migration_evidence(snapshot, evidence):
    """Validate an exact-mint migration from an independently checked source."""
    if not isinstance(evidence, dict):
        return False, "invalid_migration_evidence"
    event = evidence.get("event")
    signature = snapshot.get("lifecycle_migration_signature")
    destination_pool = snapshot.get("lifecycle_destination_pool")
    source = snapshot.get("lifecycle_source")
    if source == "pumpportal":
        source_verified = evidence.get("pumpportal_migration_event") is True
    else:
        source_verified = False
    if (
        not source_verified
        or not isinstance(event, dict)
        or event.get("txType") != "migrate"
        or event.get("mint") != snapshot.get("mint")
        or event.get("signature") != signature
        or event.get("pool") != destination_pool
        or not isinstance(signature, str)
        or not signature
        or not isinstance(destination_pool, str)
        or not destination_pool
    ):
        return False, "migration_event_missing_or_mismatched"
    received_at = _profile_time(evidence.get("received_at"))
    snapshot_time = _profile_time(snapshot.get("ts"))
    observed_at = _profile_time(snapshot.get("lifecycle_observed_at"))
    if (
        snapshot_time is None
        or observed_at is None
        or received_at is None
        or received_at != observed_at
    ):
        return False, "pumpportal_migration_observation_time_invalid"
    if received_at > snapshot_time:
        return False, "migration_event_received_after_snapshot"
    mint = snapshot.get("mint")
    if not isinstance(mint, str) or not mint:
        return False, "migration_mint_missing"
    return True, "verified_migration_event"


def _filter_profile_for_stage(stage):
    if stage == "post-migration":
        return "post_bond"
    raise ValueError(f"Unsupported callout stage: {stage!r}")


def _profile_time(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _market_source_time(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        return None
    return parsed.astimezone(UTC)


def _market_data_is_as_of(snapshot):
    source_time = _market_source_time(snapshot.get("market_source_ts"))
    snapshot_time = _profile_time(snapshot.get("ts"))
    return (
        source_time is not None
        and snapshot_time is not None
        and source_time <= snapshot_time
    )


def _recent_same_pair_price_change(
    connection, snapshot, *, minimum_gap_seconds=None,
):
    """Return a price change from a recent exact-pair observation pair."""
    if (
        snapshot.get("market_source") not in {
            "dexscreener", "solana_tracker"
        }
        or snapshot.get("market_data_status") != "complete"
        or snapshot.get("pairing_status") != "verified_exact_mint"
        or not isinstance(snapshot.get("pair_address"), str)
        or not snapshot["pair_address"]
    ):
        return None
    current_price = _number(snapshot.get("price_usd"))
    current_time = _market_source_time(snapshot.get("market_source_ts"))
    snapshot_id = snapshot.get("id")
    mint = snapshot.get("mint")
    if (
        current_price is None or current_price <= 0
        or current_time is None
        or not isinstance(snapshot_id, int) or isinstance(snapshot_id, bool)
        or not isinstance(mint, str) or not mint
    ):
        return None
    minimum_gap_seconds = _number(minimum_gap_seconds)
    if minimum_gap_seconds is None or minimum_gap_seconds <= 0:
        minimum_gap_seconds = RECENT_SAME_PAIR_MIN_GAP_SECONDS
    as_of = datetime.now(UTC)
    min_followup_time = current_time + timedelta(
        seconds=minimum_gap_seconds
    )
    max_followup_time = current_time + timedelta(
        seconds=RECENT_SAME_PAIR_MAX_GAP_SECONDS
    )
    followup = connection.execute(
        """SELECT market_source_ts,price_usd
        FROM snapshots
        WHERE mint=? AND pair_address=? AND id>? AND found=1
          AND market_source IN ('dexscreener','solana_tracker')
          AND market_data_status='complete'
          AND pairing_status='verified_exact_mint'
          AND price_usd>0 AND market_source_ts IS NOT NULL
          AND datetime(market_source_ts)>=datetime(?)
          AND datetime(market_source_ts)<=datetime(?)
          AND datetime(market_source_ts)<=datetime(?)
        ORDER BY datetime(market_source_ts) DESC,id DESC
        LIMIT 1""",
        (
            mint, snapshot["pair_address"], snapshot_id,
            min_followup_time.isoformat(), max_followup_time.isoformat(),
            as_of.isoformat(),
        ),
    ).fetchone()
    if followup is not None:
        followup_time = _market_source_time(followup["market_source_ts"])
        followup_price = _number(followup["price_usd"])
        market_data_max_age = _number(
            _load_callout_timing_config().get(
                "max_market_data_age_seconds", 180
            )
        )
        if market_data_max_age is None or market_data_max_age < 0:
            market_data_max_age = 180
        if (
            followup_time is not None
            and followup_price is not None and followup_price > 0
            and (as_of - followup_time).total_seconds()
            <= market_data_max_age
        ):
            return {
                "change_pct": (followup_price / current_price - 1) * 100,
                "elapsed_seconds": (
                    followup_time - current_time
                ).total_seconds(),
                "source": "same_pair_observations",
                "observed_after_snapshot": True,
                "observed_at": followup["market_source_ts"],
            }
    # Polling runs more frequently than the minimum momentum window. Select
    # the newest prior observation that is old enough, rather than selecting
    # the immediately previous (too recent) sample and then discarding it.
    min_prior_time = current_time - timedelta(
        seconds=minimum_gap_seconds
    )
    max_prior_time = current_time - timedelta(
        seconds=RECENT_SAME_PAIR_MAX_GAP_SECONDS
    )
    previous = connection.execute(
        """SELECT market_source_ts,price_usd
        FROM snapshots
        WHERE mint=? AND pair_address=? AND id<? AND found=1
          AND market_source IN ('dexscreener','solana_tracker')
          AND market_data_status='complete'
          AND pairing_status='verified_exact_mint'
          AND price_usd>0 AND market_source_ts IS NOT NULL
          AND datetime(market_source_ts)<=datetime(?)
          AND datetime(market_source_ts)>=datetime(?)
        ORDER BY datetime(market_source_ts) DESC,id DESC
        LIMIT 1""",
        (mint, snapshot["pair_address"], snapshot_id,
         min_prior_time.isoformat(), max_prior_time.isoformat()),
    ).fetchone()
    if previous is None:
        return None
    previous_time = _market_source_time(previous["market_source_ts"])
    previous_price = _number(previous["price_usd"])
    if previous_time is None or previous_price is None or previous_price <= 0:
        return None
    elapsed_seconds = (current_time - previous_time).total_seconds()
    if not (
        minimum_gap_seconds
        <= elapsed_seconds
        <= RECENT_SAME_PAIR_MAX_GAP_SECONDS
    ):
        return None
    return {
        "change_pct": (current_price / previous_price - 1) * 100,
        "elapsed_seconds": elapsed_seconds,
        "source": "same_pair_observations",
    }


def _profile_log_value(value):
    if isinstance(value, float) and not math.isfinite(value):
        return repr(value)
    if isinstance(value, dict):
        return {
            str(key): _profile_log_value(item)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [_profile_log_value(item) for item in value]
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return repr(value)


def _tracker_fee_observation(connection, snapshot):
    table_exists = connection.execute(
        """SELECT 1 FROM sqlite_master
        WHERE type='table' AND name='solana_tracker_token_info_observations'"""
    ).fetchone()
    if table_exists is None:
        return ObservedField(
            None,
            unavailable_reason=(
                "Solana Tracker token-info fee observations are unavailable."
            ),
        )
    row = connection.execute(
        """SELECT risk_fee_total,observed_at,status,error
        FROM solana_tracker_token_info_observations
        WHERE mint=?
          AND datetime(observed_at)<=datetime(?)
        ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1""",
        (
            snapshot.get("mint"),
            snapshot.get("eligibility_as_of", snapshot.get("ts")),
        ),
    ).fetchone()
    if row is None:
        return ObservedField(
            None,
            unavailable_reason=(
                "No successful Solana Tracker risk.fees.total observation "
                "was available by this snapshot."
            ),
        )
    if row["status"] != "success":
        detail = row["error"] or "No successful response was recorded."
        return ObservedField(
            None,
            observed_at=row["observed_at"],
            unavailable_reason=(
                "Latest Solana Tracker token-info request was "
                f"{row['status']}: {detail}"
            ),
        )
    if row["risk_fee_total"] is None:
        return ObservedField(
            None,
            observed_at=row["observed_at"],
            unavailable_reason=(
                "Solana Tracker token-info observation has no risk fee value."
            ),
        )
    value = _number(row["risk_fee_total"])
    observed_at = row["observed_at"]
    observed_time = _profile_time(observed_at)
    snapshot_time = _profile_time(
        snapshot.get("eligibility_as_of", snapshot.get("ts"))
    )
    if value is None or value < 0 or observed_time is None:
        return ObservedField(
            row["risk_fee_total"],
            observed_at=observed_at,
            unavailable_reason=(
                "Solana Tracker risk.fees.total is malformed or has invalid "
                "observation time."
            ),
        )
    return ObservedField(
        value,
        stale=(
            snapshot_time is None
            or snapshot_time - observed_time > CALLOUT_FEE_MAX_AGE
        ),
        observed_at=observed_at,
    )


def _solana_tracker_risk_score_gate(connection, snapshot):
    """Require fresh Solana Tracker risk data and defer scores above the limit."""
    columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(solana_tracker_token_info_observations)"
        )
    }
    if "risk_activity_json" not in columns:
        return {
            "status": "DEFER",
            "reason": "risk_score_schema_unavailable",
        }
    as_of = _profile_time(
        snapshot.get("eligibility_as_of", snapshot.get("ts"))
    )
    if as_of is None:
        return {
            "status": "FAIL",
            "reason": "risk_score_decision_time_unavailable",
        }
    row = connection.execute(
        """SELECT risk_activity_json,observed_at,status
        FROM solana_tracker_token_info_observations
        WHERE mint=? AND datetime(observed_at)<=datetime(?)
        ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1""",
        (snapshot.get("mint"), as_of.isoformat()),
    ).fetchone()
    if row is None:
        return {
            "status": "DEFER",
            "reason": "risk_score_observation_missing",
        }
    observed_at = _profile_time(row["observed_at"])
    age_seconds = (as_of - observed_at).total_seconds() if observed_at else None
    if (
        row["status"] != "success" or age_seconds is None
        or age_seconds < 0
        or age_seconds > CALLOUT_SECURITY_MAX_AGE.total_seconds()
    ):
        return {
            "status": "DEFER", "observed_at": row["observed_at"],
            "age_seconds": age_seconds,
            "reason": "risk_score_observation_invalid_or_stale",
        }
    try:
        activity = json.loads(row["risk_activity_json"] or "null")
    except (TypeError, json.JSONDecodeError):
        activity = None
    if (
        not isinstance(activity, dict)
        or activity.get("status") != "observed"
        or not isinstance(activity.get("risks"), list)
    ):
        return {
            "status": "DEFER", "observed_at": row["observed_at"],
            "reason": "risk_score_fields_incomplete",
            "missing_fields": (
                activity.get("missing_fields")
                if isinstance(activity, dict) else None
            ),
        }
    score = _number(activity.get("score"))
    if score is None:
        return {
            "status": "DEFER", "observed_at": row["observed_at"],
            "reason": "provider_risk_score_unavailable",
        }
    dev = activity.get("dev")
    developer_holding_pct = _number(
        dev.get("percentage") if isinstance(dev, dict) else None
    )
    if developer_holding_pct is None:
        return {
            "status": "DEFER", "observed_at": row["observed_at"],
            "provider_risk_score": score,
            "reason": "provider_developer_holding_unavailable",
            "missing_fields": ["dev.percentage"],
        }
    passed = score <= CALLOUT_SOLANA_TRACKER_MAX_RISK_SCORE
    return {
        "status": "PASS" if passed else "DEFER",
        "source": "Solana Tracker existing GET /tokens/{mint} risk response",
        "observed_at": row["observed_at"],
        "provider_risk_score": score,
        "developer_holding_pct": developer_holding_pct,
        "required": {
            "operator": "<=",
            "value": CALLOUT_SOLANA_TRACKER_MAX_RISK_SCORE,
        },
        "reason": (
            "provider_risk_score_at_or_below_maximum"
            if passed else "provider_risk_score_above_maximum_deferred"
        ),
    }


def _kol_wallet_holder_gate(connection, snapshot):
    """Require two tracked KOL wallets in the first holder page."""
    as_of = _profile_time(
        snapshot.get("eligibility_as_of", snapshot.get("ts"))
    )
    if as_of is None:
        return {
            "status": "FAIL",
            "reason": "kol_holder_decision_time_unavailable",
        }
    if connection is None:
        return {
            "status": "FAIL",
            "reason": "kol_holder_tracking_database_unavailable",
        }
    required_tables = {
        row[0] for row in connection.execute(
            """SELECT name FROM sqlite_master WHERE type='table'
            AND name IN (
                'tracked_kol_wallets',
                'solana_tracker_kol_holder_scans'
            )"""
        )
    }
    if required_tables != {
        "tracked_kol_wallets",
        "solana_tracker_kol_holder_scans",
    }:
        return {
            "status": "FAIL",
            "reason": "kol_holder_scan_schema_unavailable",
            "missing_tables": sorted({
                "tracked_kol_wallets",
                "solana_tracker_kol_holder_scans",
            } - required_tables),
        }
    tracked_wallets = [
        row[0] for row in connection.execute(
            "SELECT address FROM tracked_kol_wallets ORDER BY address"
        )
    ]
    if not tracked_wallets:
        return {
            "status": "FAIL",
            "reason": "tracked_kol_wallet_roster_unavailable",
            "observed_at": None,
            "distinct_tracked_holders": None,
            "required": {
                "operator": ">=",
                "value": KOL_NORMAL_CONFIDENCE_MIN_BUYERS,
            },
        }
    scan = connection.execute(
        """SELECT status,observed_at,pages_fetched,total_holders,
                  matched_wallets_json,tracked_wallets_json,last_error
        FROM solana_tracker_kol_holder_scans WHERE mint=?""",
        (snapshot.get("mint"),),
    ).fetchone()
    if scan is None:
        return {
            "status": "DEFER",
            "reason": "solana_tracker_holder_scan_not_available",
            "observed_at": None,
            "distinct_tracked_holders": None,
            "required": {
                "operator": ">=",
                "value": KOL_NORMAL_CONFIDENCE_MIN_BUYERS,
            },
        }
    scan_status = scan[0]
    observed_at = scan[1]
    try:
        matches = json.loads(scan[4] or "null")
        scan_wallets = json.loads(scan[5] or "null")
    except (TypeError, json.JSONDecodeError):
        matches = None
        scan_wallets = None
    if (
        not isinstance(matches, list)
        or not isinstance(scan_wallets, list)
        or scan_wallets != tracked_wallets
        or any(not isinstance(wallet, str) for wallet in matches)
    ):
        return {
            "status": "FAIL",
            "reason": "solana_tracker_holder_scan_incomplete_or_roster_changed",
            "observed_at": observed_at,
            "distinct_tracked_holders": None,
            "pages_fetched": scan[2],
            "total_holders": scan[3],
        }
    if scan_status in {"failed", "unavailable"}:
        return {
            "status": "FAIL",
            "reason": "solana_tracker_holder_scan_failed",
            "observed_at": observed_at,
            "last_error": scan[6],
            "distinct_tracked_holders": None,
            "pages_fetched": scan[2],
            "total_holders": scan[3],
        }
    observed_time = _profile_time(observed_at)
    age_seconds = (
        (as_of - observed_time).total_seconds()
        if observed_time is not None else None
    )
    if scan_status not in {"complete", "matched"}:
        return {
            "status": "DEFER",
            "reason": "solana_tracker_holder_scan_pending",
            "scan_status": scan_status,
            "observed_at": observed_at,
            "age_seconds": age_seconds,
            "distinct_tracked_holders": None,
            "pages_fetched": scan[2],
            "total_holders": scan[3],
        }
    if age_seconds is None or age_seconds < 0:
        return {
            "status": "FAIL",
            "reason": "solana_tracker_holder_scan_time_invalid",
            "scan_status": scan_status,
            "observed_at": observed_at,
            "age_seconds": age_seconds,
            "distinct_tracked_holders": None,
            "pages_fetched": scan[2],
            "total_holders": scan[3],
        }
    distinct_holders = len(set(matches).intersection(tracked_wallets))
    passed = distinct_holders >= KOL_NORMAL_CONFIDENCE_MIN_BUYERS
    return {
        "status": "PASS" if passed else "FAIL",
        "source": "Solana Tracker first paginated token-holder page",
        "as_of": as_of.isoformat(),
        "observed_at": observed_at,
        "age_seconds": age_seconds,
        "scan_status": scan_status,
        "distinct_tracked_holders": distinct_holders,
        "required": {
            "operator": ">=",
            "value": KOL_NORMAL_CONFIDENCE_MIN_BUYERS,
        },
        "pages_fetched": scan[2],
        "total_holders": scan[3],
        "reason": (
            "minimum_tracked_kol_holders_met"
            if passed else "minimum_tracked_kol_holders_not_met"
        ),
    }


def _queue_kol_holder_scan(connection, mint, now):
    tracked_wallets = [
        row[0] for row in connection.execute(
            "SELECT address FROM tracked_kol_wallets ORDER BY address"
        )
    ]
    if not tracked_wallets:
        return False
    tracked_wallets_json = _json(tracked_wallets)
    row = connection.execute(
        """SELECT tracked_wallets_json
        FROM solana_tracker_kol_holder_scans WHERE mint=?""",
        (mint,),
    ).fetchone()
    now_text = now.isoformat()
    if row is None:
        connection.execute(
            """INSERT INTO solana_tracker_kol_holder_scans
            (mint,status,requested_at,next_attempt_at,tracked_wallets_json)
            VALUES (?,'pending',?,?,?)""",
            (mint, now_text, now_text, tracked_wallets_json),
        )
        return True

    existing_wallets_json = row[0]
    try:
        existing_wallets = json.loads(existing_wallets_json or "null")
    except (TypeError, json.JSONDecodeError):
        existing_wallets = None
    if existing_wallets == tracked_wallets:
        return False

    connection.execute(
        """UPDATE solana_tracker_kol_holder_scans
        SET status='pending',requested_at=?,next_attempt_at=?,
            observed_at=NULL,cursor=NULL,pages_fetched=0,total_holders=NULL,
            matched_wallets_json='[]',tracked_wallets_json=?,
            attempts=0,last_error=NULL
        WHERE mint=?""",
        (now_text, now_text, tracked_wallets_json, mint),
    )
    return True


_POOL_SCOPED_RUGCHECK_DANGER_NAMES = frozenset({
    "large amount of lp unlocked",
    "low liquidity",
    "low amount of liquidity in the token pool",
})


def _rugcheck_market_risk_matches_snapshot(report_json, mint, pair_address):
    if not isinstance(pair_address, str) or not pair_address.strip():
        return False
    try:
        report = json.loads(report_json or "null")
    except (TypeError, json.JSONDecodeError):
        return False
    markets = report.get("markets") if isinstance(report, dict) else None
    if not isinstance(markets, list):
        return False
    mint_markets = [
        market for market in markets
        if isinstance(market, dict)
        and mint in (market.get("mintA"), market.get("mintB"))
    ]
    return (
        len(mint_markets) == 1
        and mint_markets[0].get("pubkey") == pair_address
    )


def _solana_tracker_exact_pool_liquidity_gate(
    snapshot, minimum_usd=SOLANA_TRACKER_MIN_LIQUIDITY_USD
):
    """Require fresh exact-mint Solana Tracker pool liquidity."""
    mint = snapshot.get("mint")
    pair = snapshot.get("pair_address")
    source_time = _market_source_time(snapshot.get("market_source_ts"))
    as_of = _profile_time(
        snapshot.get("eligibility_as_of", snapshot.get("ts"))
    )
    snapshot_time = _profile_time(snapshot.get("ts"))
    liquidity = _number(snapshot.get("liquidity_usd"))
    if (
        snapshot.get("market_source") != "solana_tracker"
        or snapshot.get("market_data_status") != "complete"
        or snapshot.get("pairing_status") != "verified_exact_mint"
        or snapshot.get("target_token_mint") != mint
        or not isinstance(mint, str) or not mint
        or not isinstance(pair, str) or not pair
        or source_time is None or as_of is None or snapshot_time is None
        or source_time > snapshot_time or source_time > as_of
        or (as_of - source_time).total_seconds()
        > MAX_MARKET_EVIDENCE_AGE.total_seconds()
        or liquidity is None or liquidity < 0
    ):
        return {
            "status": "UNSUPPORTED",
            "reason": "solana_tracker_exact_pool_liquidity_missing_invalid_or_stale",
            "source": "Solana Tracker exact-mint snapshot liquidity_usd",
            "pair_address": pair,
            "market_source_ts": snapshot.get("market_source_ts"),
        }
    passed = liquidity >= minimum_usd
    return {
        "status": "PASS" if passed else "FAIL",
        "observed_value_usd": liquidity,
        "required": {
            "operator": ">=",
            "value_usd": minimum_usd,
        },
        "source": "Solana Tracker exact-mint snapshot liquidity_usd",
        "pair_address": pair,
        "observed_at": snapshot.get("market_source_ts"),
        "reason": (
            "solana_tracker_exact_pool_liquidity_at_or_above_minimum"
            if passed else "solana_tracker_exact_pool_liquidity_below_minimum"
        ),
    }


def _holder_concentration_gate_allows_callout(gate):
    return (
        isinstance(gate, dict)
        and (
            gate.get("status") == "PASS"
            or (
                gate.get("status") == "UNSUPPORTED"
                and gate.get("reason")
                == "holder_concentration_coverage_incomplete"
            )
        )
    )


def _fetch_final_rugcheck_report(mint, *, immediate=False):
    global FINAL_RUGCHECK_LAST_REQUEST_AT

    from app import rugcheck_logger

    with FINAL_RUGCHECK_REQUEST_LOCK:
        with httpx.Client(timeout=20.0, follow_redirects=False) as client:
            result = rugcheck_logger.fetch_report(
                client,
                mint,
                None if immediate else FINAL_RUGCHECK_LAST_REQUEST_AT,
                immediate=immediate,
                force_refresh=True,
            )
        (
            status, _values, succeeded, _rate_limits, last_request_at,
            report, _parse_status, error_info,
        ) = result
        FINAL_RUGCHECK_LAST_REQUEST_AT = last_request_at

    return {
        "http_status": status,
        "succeeded": succeeded,
        "report": report,
        "error": error_info,
    }


def _is_rugcheck_holder_warning(item):
    name = item.get("name")
    return isinstance(name, str) and "holder" in name.casefold()


def _rugcheck_report_blocking_warning_items(report):
    if not isinstance(report, dict):
        return None
    risks = report.get("risks")
    if not isinstance(risks, list):
        return None
    warning_items = []
    for item in risks:
        if not isinstance(item, dict):
            return None
        level = item.get("level")
        if not isinstance(level, str) or level.strip().casefold() not in {
            "danger", "warn", "info",
        }:
            return None
        if (
            level.strip().casefold() == "warn"
            and not _is_rugcheck_holder_warning(item)
        ):
            warning_items.append(item)
    return warning_items


def _final_rugcheck_liquidity_check(
    mint, *, retry_attempt=False, metric_set="main",
):
    if metric_set == "main":
        retry_floor_usd = FINAL_RUGCHECK_RETRY_FLOOR_USD
        retry_pass_usd = FINAL_RUGCHECK_RETRY_PASS_USD
    elif metric_set == "test_only":
        retry_floor_usd = TEST_ONLY_FINAL_RUGCHECK_RETRY_FLOOR_USD
        retry_pass_usd = TEST_ONLY_FINAL_RUGCHECK_RETRY_PASS_USD
    else:
        raise ValueError(f"Unknown callout metric set: {metric_set!r}")
    required_liquidity = {
        "operator": ">=",
        "value_usd": (
            retry_pass_usd if retry_attempt else retry_floor_usd
        ),
    }
    # Unusable responses get a few immediate attempts; a zero value is
    # handled by one scheduled recheck in the scanner.
    max_attempts = FINAL_RUGCHECK_CONFIRMATION_MAX_ATTEMPTS
    result = None
    error = None
    total_liquidity = None
    last_exception = None
    for attempt in range(max_attempts):
        try:
            result = _fetch_final_rugcheck_report(
                mint, immediate=(attempt > 0)
            )
        except httpx.HTTPError as request_error:
            last_exception = request_error
            error = None
            if attempt + 1 < max_attempts:
                LOGGER.warning(
                    "Final RugCheck confirmation request failed; retrying "
                    "immediately mint=%s attempt=%s/%s error_type=%s",
                    mint, attempt + 1, max_attempts,
                    type(request_error).__name__,
                )
                continue
            return {
                "status": "FAIL",
                "action": "block",
                "reason": "final_rugcheck_request_failed",
                "error_type": type(request_error).__name__,
                "attempts": attempt + 1,
                "required": required_liquidity,
            }

        report = result.get("report")
        error = result.get("error")
        if result.get("succeeded") and isinstance(report, dict):
            warning_items = _rugcheck_report_blocking_warning_items(report)
            if warning_items is None:
                if attempt + 1 < max_attempts:
                    LOGGER.warning(
                        "Final RugCheck risk evidence was incomplete; "
                        "retrying immediately mint=%s attempt=%s/%s",
                        mint, attempt + 1, max_attempts,
                    )
                    continue
                return {
                    "status": "FAIL",
                    "action": "block",
                    "reason": "final_rugcheck_risk_evidence_unavailable",
                    "attempts": attempt + 1,
                    "required": required_liquidity,
                }
            if warning_items:
                return {
                    "status": "FAIL",
                    "action": "block",
                    "reason": "final_rugcheck_warning_present",
                    "warn_risk_count": len(warning_items),
                    "warn_risks": [
                        item.get("name") for item in warning_items
                    ],
                    "attempts": attempt + 1,
                    "required": required_liquidity,
                }
            total_liquidity = _number(report.get("totalMarketLiquidity"))
            if total_liquidity is not None and total_liquidity >= 0:
                break
        if attempt + 1 < max_attempts:
            LOGGER.warning(
                "Final RugCheck confirmation returned no usable liquidity; "
                "retrying immediately mint=%s attempt=%s/%s http_status=%s "
                "error_category=%s",
                mint, attempt + 1, max_attempts, result.get("http_status"),
                error.get("category") if isinstance(error, dict) else None,
            )
            continue

        if not result.get("succeeded") or not isinstance(report, dict):
            return {
                "status": "FAIL",
                "action": "block",
                "reason": "final_rugcheck_report_unavailable",
                "http_status": result.get("http_status"),
                "error_category": (
                    error.get("category") if isinstance(error, dict) else None
                ),
                "attempts": attempt + 1,
                "required": required_liquidity,
            }
        return {
            "status": "FAIL",
            "action": "block",
            "reason": "final_rugcheck_liquidity_unavailable",
            "http_status": result.get("http_status"),
            "attempts": attempt + 1,
            "required": required_liquidity,
        }

    if total_liquidity is None or result is None:
        return {
            "status": "FAIL",
            "action": "block",
            "reason": "final_rugcheck_report_unavailable",
            "error_type": (
                type(last_exception).__name__ if last_exception else None
            ),
            "attempts": max_attempts,
            "required": required_liquidity,
        }

    attempt_count = attempt + 1
    if total_liquidity == 0:
        LOGGER.warning(
            "Final RugCheck liquidity was zero; retrying immediately mint=%s "
            "retry_attempt=%s",
            mint,
            retry_attempt,
        )
        try:
            zero_retry_result = _fetch_final_rugcheck_report(
                mint, immediate=True
            )
        except httpx.HTTPError as request_error:
            return {
                "status": "FAIL",
                "action": "block",
                "reason": "final_rugcheck_zero_liquidity_retry_request_failed",
                "error_type": type(request_error).__name__,
                "observed_value_usd": 0.0,
                "attempts": attempt_count + 1,
                "source": "totalMarketLiquidity",
                "required": required_liquidity,
            }
        attempt_count += 1
        zero_retry_report = zero_retry_result.get("report")
        if (
            not zero_retry_result.get("succeeded")
            or not isinstance(zero_retry_report, dict)
        ):
            return {
                "status": "FAIL",
                "action": "block",
                "reason": "final_rugcheck_zero_liquidity_retry_unavailable",
                "http_status": zero_retry_result.get("http_status"),
                "observed_value_usd": 0.0,
                "attempts": attempt_count,
                "source": "totalMarketLiquidity",
                "required": required_liquidity,
            }
        warning_items = _rugcheck_report_blocking_warning_items(
            zero_retry_report
        )
        if warning_items is None:
            return {
                "status": "FAIL",
                "action": "block",
                "reason": "final_rugcheck_risk_evidence_unavailable",
                "observed_value_usd": 0.0,
                "attempts": attempt_count,
                "required": required_liquidity,
            }
        if warning_items:
            return {
                "status": "FAIL",
                "action": "block",
                "reason": "final_rugcheck_warning_present",
                "warn_risk_count": len(warning_items),
                "warn_risks": [
                    item.get("name") for item in warning_items
                ],
                "observed_value_usd": 0.0,
                "attempts": attempt_count,
                "required": required_liquidity,
            }
        zero_retry_liquidity = _number(
            zero_retry_report.get("totalMarketLiquidity")
        )
        if zero_retry_liquidity is None or zero_retry_liquidity < 0:
            return {
                "status": "FAIL",
                "action": "block",
                "reason": "final_rugcheck_zero_liquidity_retry_unavailable",
                "http_status": zero_retry_result.get("http_status"),
                "observed_value_usd": 0.0,
                "attempts": attempt_count,
                "source": "totalMarketLiquidity",
                "required": required_liquidity,
            }
        result = zero_retry_result
        total_liquidity = zero_retry_liquidity
        if total_liquidity == 0:
            return {
                "status": "FAIL",
                "action": "block",
                "reason": "final_rugcheck_liquidity_still_zero_after_retry",
                "http_status": result.get("http_status"),
                "observed_value_usd": total_liquidity,
                "attempts": attempt_count,
                "source": "totalMarketLiquidity",
                "required": required_liquidity,
            }

    if total_liquidity < retry_floor_usd:
        return {
            "status": "FAIL",
            "action": "block",
            "reason": "final_rugcheck_liquidity_below_retry_floor",
            "http_status": result.get("http_status"),
            "observed_value_usd": total_liquidity,
            "attempts": attempt_count,
            "source": "totalMarketLiquidity",
            "required": required_liquidity,
        }

    if not retry_attempt:
        return {
            "status": "RETRY",
            "action": "defer",
            "reason": "final_rugcheck_confirmation_retry_required",
            "http_status": result.get("http_status"),
            "observed_value_usd": total_liquidity,
            "attempts": attempt_count,
            "source": "totalMarketLiquidity",
            "retry_after_seconds": FINAL_RUGCHECK_RETRY_DELAY_SECONDS,
            "required_on_retry": {
                "operator": ">=",
                "value_usd": retry_pass_usd,
            },
        }

    passed = total_liquidity >= retry_pass_usd
    return {
        "status": "PASS" if passed else "FAIL",
        "action": "allow" if passed else "block",
        "reason": (
            "final_rugcheck_retry_liquidity_at_or_above_threshold"
            if passed else "final_rugcheck_retry_liquidity_below_threshold"
        ),
        "http_status": result.get("http_status"),
        "observed_value_usd": total_liquidity,
        "attempts": attempt_count,
        "source": "totalMarketLiquidity",
        "required": {
            "operator": ">=",
            "value_usd": retry_pass_usd,
        },
    }


def _reclassify_final_rugcheck_liquidity_check(
    check, *, retry_attempt, metric_set
):
    if metric_set != "test_only":
        raise ValueError(f"Unknown callout metric set: {metric_set!r}")
    liquidity = _number(check.get("observed_value_usd"))
    floor = TEST_ONLY_FINAL_RUGCHECK_RETRY_FLOOR_USD
    threshold = (
        TEST_ONLY_FINAL_RUGCHECK_RETRY_PASS_USD
        if retry_attempt else floor
    )
    required = {"operator": ">=", "value_usd": threshold}
    if liquidity is None:
        return {**check, "required": required}
    if liquidity < floor:
        return {
            **check,
            "status": "FAIL",
            "action": "block",
            "reason": "final_rugcheck_liquidity_below_retry_floor",
            "required": required,
        }
    if not retry_attempt:
        return {
            **check,
            "status": "RETRY",
            "action": "defer",
            "reason": "final_rugcheck_confirmation_retry_required",
            "retry_after_seconds": FINAL_RUGCHECK_RETRY_DELAY_SECONDS,
            "required_on_retry": {
                "operator": ">=",
                "value_usd": TEST_ONLY_FINAL_RUGCHECK_RETRY_PASS_USD,
            },
        }
    passed = liquidity >= TEST_ONLY_FINAL_RUGCHECK_RETRY_PASS_USD
    return {
        **check,
        "status": "PASS" if passed else "FAIL",
        "action": "allow" if passed else "block",
        "reason": (
            "test_only_final_rugcheck_liquidity_at_or_above_threshold"
            if passed else "test_only_final_rugcheck_liquidity_below_threshold"
        ),
        "required": required,
    }


def _record_final_rugcheck_decision(
    connection, snapshot, stage, metric_set, final_check, *, retry_attempt
):
    checks = _read_eligibility_checks(
        connection, snapshot["id"], metric_set
    )
    if retry_attempt:
        initial = checks.get("final_rugcheck_liquidity_initial")
        if not isinstance(initial, dict):
            initial = checks.get("final_rugcheck_liquidity")
        initial_value = (
            _number(initial.get("observed_value_usd"))
            if isinstance(initial, dict) else None
        )
        floor = (
            FINAL_RUGCHECK_RETRY_FLOOR_USD
            if metric_set == "main"
            else TEST_ONLY_FINAL_RUGCHECK_RETRY_FLOOR_USD
        )
        if isinstance(initial, dict) and initial_value is not None:
            checks["final_rugcheck_liquidity_initial"] = {
                **initial,
                "status": "PASS",
                "action": "allow_after_confirmation",
                "reason": "initial_rugcheck_liquidity_floor_passed",
                "required": {"operator": ">=", "value_usd": floor},
            }
    checks["final_rugcheck_liquidity"] = final_check
    decision_status = (
        "PENDING" if final_check.get("status") == "RETRY"
        else "ELIGIBLE" if final_check.get("status") == "PASS"
        else "INELIGIBLE"
    )
    _persist_eligibility_decision(
        connection,
        snapshot,
        stage,
        checks,
        decision_status=decision_status,
        metric_set=metric_set,
    )
    return checks, decision_status


def _fetch_initial_rugcheck_observation(connection, snapshot):
    """Fetch fresh risk evidence, retrying three times without delay."""
    global FINAL_RUGCHECK_LAST_REQUEST_AT

    from app import rugcheck_logger

    mint = snapshot.get("mint")
    snapshot_id = snapshot.get("id")
    if not isinstance(mint, str) or snapshot_id is None:
        return None, {"attempts": 0, "reason": "snapshot_identity_missing"}

    candidate = {
        "mint": mint,
        "snapshot_id": snapshot_id,
        "ts": datetime.now(UTC).isoformat(),
        "liquidity_usd": snapshot.get("liquidity_usd"),
        "mcap": snapshot.get("market_cap_usd", snapshot.get("mcap")),
        "known_pool_addresses": rugcheck_logger.known_pool_addresses_for_mint(
            connection, mint
        ),
    }
    last_status = None
    last_error = None
    with FINAL_RUGCHECK_REQUEST_LOCK:
        with httpx.Client(timeout=20.0, follow_redirects=False) as client:
            for attempt in range(1, FINAL_RUGCHECK_CONFIRMATION_MAX_ATTEMPTS + 1):
                result = rugcheck_logger.fetch_report(
                    client,
                    mint,
                    FINAL_RUGCHECK_LAST_REQUEST_AT,
                    immediate=True,
                    force_refresh=True,
                )
                (
                    status, values, succeeded, _rate_limits, last_request_at,
                    report, parse_status, error_info,
                ) = result
                FINAL_RUGCHECK_LAST_REQUEST_AT = last_request_at
                last_status = status
                last_error = error_info
                if succeeded and isinstance(report, dict):
                    observation = rugcheck_logger.make_check_row(
                        candidate,
                        status,
                        values,
                        report=report,
                        report_parse_status=parse_status,
                        error_info=error_info,
                    )
                    if (
                        observation.get("report_semantic_status")
                        in {"valid", "partial"}
                        and observation.get("report_freshness_status")
                        not in {"invalid", "future"}
                    ):
                        observation["_initial_gate_attempts"] = attempt
                        LOGGER.info(
                            "Initial RugCheck risk request succeeded mint=%s "
                            "attempt=%s/%s refresh=true",
                            mint, attempt,
                            FINAL_RUGCHECK_CONFIRMATION_MAX_ATTEMPTS,
                        )
                        return observation, None
                if attempt < FINAL_RUGCHECK_CONFIRMATION_MAX_ATTEMPTS:
                    LOGGER.warning(
                        "Initial RugCheck risk request returned no usable "
                        "report; retrying immediately mint=%s attempt=%s/%s "
                        "http_status=%s error_category=%s",
                        mint,
                        attempt,
                        FINAL_RUGCHECK_CONFIRMATION_MAX_ATTEMPTS,
                        status,
                        error_info.get("category")
                        if isinstance(error_info, dict) else None,
                    )
    return None, {
        "attempts": FINAL_RUGCHECK_CONFIRMATION_MAX_ATTEMPTS,
        "http_status": last_status,
        "error": last_error,
        "reason": "fresh_rugcheck_report_unavailable",
    }


def _rug_risk_gate(
    connection, snapshot, *, check_holder_concentration=True,
    check_market_risk_scope=True, refresh_report=False,
):
    """Reject missing/stale RugCheck evidence and blocking risks.

    RugCheck's score scale is undocumented, so only its explicit rugged flag,
    non-liquidity danger labels, and measured non-pool holder concentration
    are used here. Its pool-liquidity and unlocked-LP findings require exact
    pool confirmation from the market-data provider before eligibility.
    A sole Missing metadata finding and incomplete holder coverage remain
    non-blocking; known concentration violations still fail.
    """
    as_of = _profile_time(snapshot.get("eligibility_as_of")) or datetime.now(UTC)
    mint = snapshot.get("mint")
    row = None
    fresh_failure = None
    if refresh_report:
        row, fresh_failure = _fetch_initial_rugcheck_observation(
            connection, snapshot
        )
        if row is not None and isinstance(row, dict):
            as_of = _profile_time(row.get("observed_at"))
    elif connection is not None and isinstance(mint, str) and as_of is not None:
        row = connection.execute(
            """SELECT observed_at,http_status,report_parse_status,
                      report_semantic_status,rugged,danger_risk_count,
                      warn_risk_count,top1_nonpool_pct,top5_nonpool_pct,
                      top10_nonpool_pct,risks_json,top_holders_json,
                      report_json,creator
               FROM security_observations
               WHERE mint=? AND datetime(observed_at)<=datetime(?)
               ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1""",
            (mint, as_of.isoformat()),
        ).fetchone()
    if row is None:
        return {
            "status": "UNSUPPORTED",
            "report_refresh": fresh_failure,
            "holder_concentration_gate": {
                "status": "UNSUPPORTED",
                "reason": "no_exact_mint_rugcheck_observation_as_of_decision",
                "limits_pct": CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT,
            },
            "reason": "no_exact_mint_rugcheck_observation_as_of_decision",
        }
    observed_at = _profile_time(row["observed_at"])
    age_seconds = (
        (as_of - observed_at).total_seconds()
        if observed_at is not None else None
    )
    if (
        row["http_status"] != 200
        or row["report_parse_status"] != "valid"
        # A report can be partial because an unrelated RugCheck field is
        # malformed or undocumented. Its exact-mint holder evidence remains
        # usable when the holder payload itself is present and complete; the
        # concentration checks below validate that evidence independently.
        or row["report_semantic_status"] not in {"valid", "partial"}
        or age_seconds is None
        or age_seconds < 0
        or age_seconds > CALLOUT_SECURITY_MAX_AGE.total_seconds()
    ):
        return {
            "status": "UNSUPPORTED",
            "holder_concentration_gate": {
                "status": "UNSUPPORTED",
                "reason": "rugcheck_observation_invalid_or_stale",
                "observed_at": row["observed_at"],
                "limits_pct": CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT,
            },
            "observed_at": row["observed_at"],
            "age_seconds": age_seconds,
            "reason": "rugcheck_observation_invalid_or_stale",
        }

    rugged = row["rugged"]
    danger_count = row["danger_risk_count"]
    warn_count = row["warn_risk_count"]
    try:
        risk_items = json.loads(row["risks_json"])
    except (TypeError, ValueError, json.JSONDecodeError):
        risk_items = None
    if (
        rugged not in (0, 1, False, True)
        or not isinstance(danger_count, int) or isinstance(danger_count, bool)
        or danger_count < 0
        or not isinstance(warn_count, int) or isinstance(warn_count, bool)
        or warn_count < 0
        or not isinstance(risk_items, list)
        or any(not isinstance(item, dict) for item in risk_items)
    ):
        return {
            "status": "UNSUPPORTED",
            "holder_concentration_gate": {
                "status": "UNSUPPORTED",
                "reason": "rugcheck_risk_evidence_missing_or_malformed",
                "limits_pct": CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT,
            },
            "observed_at": row["observed_at"],
            "reason": "rugcheck_risk_evidence_missing_or_malformed",
        }
    risk_levels = []
    for item in risk_items:
        level = item.get("level")
        if not isinstance(level, str) or level.strip().casefold() not in {
            "danger", "warn", "info",
        }:
            return {
                "status": "UNSUPPORTED",
                "holder_concentration_gate": {
                    "status": "UNSUPPORTED",
                    "reason": "rugcheck_risk_severity_missing_or_unrecognized",
                    "limits_pct": CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT,
                },
                "observed_at": row["observed_at"],
                "risk": item,
                "reason": "rugcheck_risk_severity_missing_or_unrecognized",
            }
        risk_levels.append(level.strip().casefold())
    observed_danger_count = sum(level == "danger" for level in risk_levels)
    observed_warn_count = sum(level == "warn" for level in risk_levels)
    if (
        danger_count != observed_danger_count
        or warn_count != observed_warn_count
    ):
        return {
            "status": "UNSUPPORTED",
            "holder_concentration_gate": {
                "status": "UNSUPPORTED",
                "reason": "rugcheck_risk_counts_do_not_match_risk_list",
                "limits_pct": CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT,
            },
            "observed_at": row["observed_at"],
            "reported_danger_risk_count": danger_count,
            "risk_list_danger_count": observed_danger_count,
            "reported_warn_risk_count": warn_count,
            "risk_list_warn_count": observed_warn_count,
            "reason": "rugcheck_risk_counts_do_not_match_risk_list",
        }
    danger_items = [
        item for item, level in zip(risk_items, risk_levels)
        if level == "danger"
    ]
    # Pool-liquidity labels can lag or describe a different pool. Keep these
    # risks active, but defer their eligibility effect to the cross-provider
    # exact-pool confirmation gate. Pump.fun's unlocked migration LP is not,
    # by itself, proof of insufficient liquidity or a rug.
    rugcheck_liquidity_items = [
        item for item in danger_items
        if str(item.get("name") or "").strip().casefold() in {
            "low liquidity",
            "large amount of lp unlocked",
        }
    ]
    creator = str(row["creator"] or "").strip()
    creator_history_exception = (
        creator in RESPECTED_RUGCHECK_CREATOR_EXCEPTIONS
    )
    ignored_danger_items = [
        item for item in danger_items
        if str(item.get("name") or "").strip().casefold()
        == "missing metadata"
        or (
            creator_history_exception
            and "creator history" in str(
                item.get("name") or ""
            ).strip().casefold()
            and "rugged" in str(
                item.get("name") or ""
            ).strip().casefold()
        )
    ]
    blocking_danger_items = [
        item for item in danger_items
        if item not in rugcheck_liquidity_items
        and item not in ignored_danger_items
    ]
    warn_items = [
        item for item, level in zip(risk_items, risk_levels)
        if level == "warn"
    ]
    ignored_holder_warn_items = [
        item for item in warn_items if _is_rugcheck_holder_warning(item)
    ]
    blocking_warn_items = [
        item for item in warn_items
        if not _is_rugcheck_holder_warning(item)
    ]
    risk_reasons = []
    if rugged in (1, True):
        risk_reasons.append("rugcheck_explicitly_marks_token_rugged")
    if blocking_danger_items:
        risk_reasons.append("rugcheck_reports_danger_level_risks")
    if blocking_warn_items:
        risk_reasons.append(
            "rugcheck_reports_warning_level_risks"
        )
    if risk_reasons:
        return {
            "status": "FAIL",
            "holder_concentration_gate": {
                "status": "NOT_EVALUATED",
                "reason": "rugcheck_risk_veto",
                "limits_pct": CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT,
            },
            "observed_at": row["observed_at"],
            "rugged": rugged,
            "danger_risk_count": danger_count,
            "warn_risk_count": warn_count,
            "danger_risks": blocking_danger_items,
            "blocking_warn_risks": blocking_warn_items,
            "ignored_holder_warn_risks": [
                item.get("name") for item in ignored_holder_warn_items
            ],
            "ignored_danger_risks": [
                item.get("name") for item in ignored_danger_items
            ],
            "ignored_holder_warn_risks": [
                item.get("name") for item in ignored_holder_warn_items
            ],
            "rugcheck_liquidity_risk_signals": rugcheck_liquidity_items,
            "liquidity_confirmation_required": bool(rugcheck_liquidity_items),
            "warn_risks": warn_items,
            "reasons": risk_reasons,
        }

    # The stored top-N percentages are not sufficient by themselves: older
    # parser versions summed only the first ten raw holders, including pools.
    # Recompute from the retained holder list and require ten known non-pool
    # balances so the top-ten maximum cannot pass on partial coverage.
    try:
        holders = json.loads(row["top_holders_json"] or "null")
    except (TypeError, json.JSONDecodeError):
        holders = None
    owner_percentages = {}
    unidentified_nonpool_count = 0
    invalid_nonpool_percentage_count = 0
    if isinstance(holders, list):
        for holder in holders:
            if not isinstance(holder, dict) or holder.get("pool") is not False:
                continue
            percentage = _number(holder.get("pct"))
            if percentage is None or percentage < 0 or percentage > 100:
                invalid_nonpool_percentage_count += 1
                continue
            owner = holder.get("owner")
            if not isinstance(owner, str) or not owner.strip():
                unidentified_nonpool_count += 1
                continue
            owner = owner.strip()
            owner_percentages[owner] = (
                owner_percentages.get(owner, 0.0) + percentage
            )
    nonpool_percentages = list(owner_percentages.values())
    nonpool_percentages.sort(reverse=True)
    incomplete_holder_rows = (
        unidentified_nonpool_count + invalid_nonpool_percentage_count
    )
    required_counts = {
        "top1_nonpool_pct": 1,
        "top5_nonpool_pct": 5,
        "top10_nonpool_pct": 10,
    }
    concentrations = {}
    missing_coverage = {}
    violations = {}
    for field, required_count in required_counts.items():
        available_count = min(required_count, len(nonpool_percentages))
        partial_value = (
            sum(nonpool_percentages[:available_count])
            if available_count else None
        )
        if available_count < required_count or incomplete_holder_rows:
            # A partial sum can prove a violation, but cannot prove a pass.
            if (
                partial_value is not None
                and partial_value > CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT[field]
            ):
                violations[field] = {
                    "observed_lower_bound_pct": partial_value,
                    "maximum_pct": CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT[field],
                    "coverage_count": available_count,
                    "required_count": required_count,
                    "incomplete_holder_rows": incomplete_holder_rows,
                }
            else:
                missing_coverage[field] = {
                    "available_count": available_count,
                    "required_count": required_count,
                    "observed_lower_bound_pct": partial_value,
                    "incomplete_holder_rows": incomplete_holder_rows,
                }
            continue
        concentrations[field] = partial_value
        limit = CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT[field]
        if partial_value > limit:
            violations[field] = {
                "observed_pct": partial_value,
                "maximum_pct": limit,
            }
    holder_gate_status = (
        "FAIL" if violations else "UNSUPPORTED" if missing_coverage else "PASS"
    )
    holder_gate_reason = (
        "holder_concentration_exceeds_maximum" if violations
        else "holder_concentration_coverage_incomplete" if missing_coverage
        else "all_holder_concentration_maxima_passed"
    )
    holder_gate = {
        "status": holder_gate_status,
        "reason": holder_gate_reason,
        "observed_nonpool_holder_count": len(nonpool_percentages),
        "unidentified_nonpool_holder_rows": unidentified_nonpool_count,
        "invalid_nonpool_percentage_rows": invalid_nonpool_percentage_count,
        "observed_pct": concentrations,
        "limits_pct": CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT,
        "required_coverage": required_counts,
        "missing_coverage": missing_coverage,
        "violations": violations,
        "observed_at": row["observed_at"],
    }
    if check_holder_concentration and holder_gate["status"] == "FAIL":
        return {
            "status": "FAIL",
            "holder_concentration_gate": holder_gate,
            "observed_at": row["observed_at"],
            "rugged": rugged,
            "danger_risk_count": danger_count,
            "warn_risk_count": warn_count,
            "concentration_pct": concentrations,
            "limits_pct": CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT,
            "reasons": ["holder_concentration_exceeds_configured_maximum"],
        }
    if check_holder_concentration and holder_gate["status"] != "PASS":
        return {
            "status": (
                "PASS"
                if holder_gate["reason"]
                == "holder_concentration_coverage_incomplete"
                else "UNSUPPORTED"
            ),
            "holder_concentration_gate": holder_gate,
            "observed_at": row["observed_at"],
            "rugged": rugged,
            "danger_risk_count": danger_count,
            "warn_risk_count": warn_count,
            "concentration_pct": concentrations,
            "limits_pct": CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT,
            "reason": holder_gate["reason"],
            "ignored_danger_risks": [
                item.get("name") for item in ignored_danger_items
            ],
            "ignored_holder_warn_risks": [
                item.get("name") for item in ignored_holder_warn_items
            ],
            "rugcheck_liquidity_risk_signals": rugcheck_liquidity_items,
            "liquidity_confirmation_required": bool(rugcheck_liquidity_items),
        }
    if not check_holder_concentration:
        holder_gate = {
            "status": "NOT_APPLICABLE",
            "reason": "stage_uses_single_cluster_threshold_instead",
            "observed_at": row["observed_at"],
        }
    return {
        "status": "PASS",
        "holder_concentration_gate": holder_gate,
        "observed_at": row["observed_at"],
        "rugged": rugged,
        "danger_risk_count": danger_count,
        "warn_risk_count": warn_count,
        "concentration_pct": concentrations,
        "limits_pct": CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT,
        "reason": (
            "missing_metadata_only_rugcheck_danger_ignored"
            if ignored_danger_items
            and all(
                str(item.get("name") or "").strip().casefold()
                == "missing metadata"
                for item in ignored_danger_items
            )
            and not blocking_danger_items
            and not rugcheck_liquidity_items
            else "creator_history_rugcheck_danger_ignored"
            if creator_history_exception
            and ignored_danger_items
            and not blocking_danger_items
            and not rugcheck_liquidity_items
            else "rugcheck_liquidity_risks_require_exact_pool_confirmation"
            if rugcheck_liquidity_items
            else "valid_rugcheck_report_passed_hard_risk_and_holder_limits"
        ),
        "ignored_danger_risks": [
            item.get("name") for item in ignored_danger_items
        ],
        "ignored_holder_warn_risks": [
            item.get("name") for item in ignored_holder_warn_items
        ],
        "informational_warn_risks": warn_items,
        "rugcheck_liquidity_risk_signals": rugcheck_liquidity_items,
        "liquidity_confirmation_required": bool(rugcheck_liquidity_items),
    }






def _filter_profile_observation(
    row, snapshot, fee_observation=None, authority_evidence=None,
    token_profile=None,
):
    market_as_of = _market_data_is_as_of(snapshot)
    market_unavailable = (
        None if market_as_of
        else "Market source timestamp is missing, invalid, non-UTC, or later "
        "than the snapshot decision cutoff."
    )
    observation = {
        "mint": snapshot.get("mint"),
        "as_of": snapshot.get(
            "eligibility_as_of", snapshot.get("ts")
        ),
        "authority_evidence": authority_evidence,
        "market_cap_usd": ObservedField(
            snapshot["market_cap_usd"],
            observed_at=snapshot.get("market_source_ts"),
            unavailable_reason=market_unavailable,
        ),
        "liquidity_usd": ObservedField(
            snapshot.get("liquidity_usd"),
            observed_at=snapshot.get("market_source_ts"),
            unavailable_reason=market_unavailable,
        ),
        "global_fees_paid_sol": fee_observation or ObservedField(
            None,
            unavailable_reason=(
                "Solana Tracker risk.fees.total is unavailable; the "
                "configured 1-SOL minimum cannot be evaluated."
            ),
        ),
    }
    profile = token_profile if isinstance(token_profile, dict) else {}
    links = profile.get("social_links")
    profile_mint = profile.get("mint")
    profile_source = profile.get("source")
    profile_time = _profile_time(profile.get("observed_at"))
    snapshot_time = _profile_time(
        snapshot.get("eligibility_as_of", snapshot.get("ts"))
    )
    exact_tracker_profile = (
        profile_source == "solana_tracker_token_info"
        and profile_mint == snapshot.get("mint")
        and profile_time is not None
        and snapshot_time is not None
        and profile_time <= snapshot_time
    )
    if exact_tracker_profile and isinstance(links, list):
        if links:
            observation["has_social"] = 1
        else:
            observation["has_social"] = ObservedField(
                None,
                observed_at=profile.get("observed_at"),
                unavailable_reason=(
                    "Solana Tracker exact-mint profile was observed without "
                    "social links."
                ),
            )
    elif exact_tracker_profile:
        observation["has_social"] = ObservedField(
            None,
            observed_at=profile.get("observed_at"),
            unavailable_reason=(
                "Solana Tracker token profile has no valid social-link list."
            ),
        )
    else:
        observation["has_social"] = ObservedField(
            None,
            observed_at=profile.get("observed_at"),
            unavailable_reason=(
                "No valid exact-mint Solana Tracker token profile with "
                "social links was available by this snapshot."
            ),
        )

    return observation


def _minimum_x_post_views():
    raw = os.getenv("HUNTER_MIN_X_POST_VIEWS", "")
    try:
        value = int(raw) if raw else DEFAULT_MIN_X_POST_VIEWS
    except (TypeError, ValueError):
        value = DEFAULT_MIN_X_POST_VIEWS
    return value if 1 <= value <= 1_000_000_000 else DEFAULT_MIN_X_POST_VIEWS


def _x_account_attention_gate(token_profile, mint):
    """Reject low measured X post views; profile follower counts are informational."""
    minimum_views = _minimum_x_post_views()
    profile = token_profile if isinstance(token_profile, dict) else {}
    result = {
        "status": "NOT_CONFIGURED",
        "views_status": "NOT_CONFIGURED",
        "reason": "x_attention_data_unavailable_non_blocking",
        "required_post_views": minimum_views,
        "source": "X public profile/post linked by exact-mint Solana Tracker token info",
    }
    if (
        profile.get("source") != "solana_tracker_token_info"
        or profile.get("mint") != mint
        or profile.get("status") != "available"
        or profile.get("freshness") != "fresh"
    ):
        result["reason"] = "fresh_exact_mint_social_profile_unavailable_non_blocking"
        return result
    source_url = None
    for link in profile.get("social_links", []):
        if not isinstance(link, dict) or not isinstance(link.get("url"), str):
            continue
        host = (urlparse(link["url"]).hostname or "").lower().removeprefix("www.")
        if host in {"x.com", "twitter.com"}:
            source_url = link["url"]
            break
    if source_url is None:
        result["reason"] = "exact_mint_x_profile_link_missing_non_blocking"
        return result
    result["source_url"] = source_url
    try:
        evidence = scrape_x_evidence(source_url, include_posts=True)
    except Exception as error:
        result["reason"] = f"x_profile_fetch_{type(error).__name__}_non_blocking"
        return result
    x_profile = evidence.get("x_profile") if isinstance(evidence, dict) else None
    followers = (
        x_profile.get("followers_count")
        if isinstance(x_profile, dict) else None
    )
    if (
        not isinstance(followers, bool)
        and isinstance(followers, int)
        and followers >= 0
    ):
        result["observed_followers"] = followers
        result["handle"] = x_profile.get("handle")
        result["observed_at"] = x_profile.get("observed_at")

    posts = evidence.get("posts", []) if isinstance(evidence, dict) else []
    post = posts[0] if isinstance(posts, list) and posts else None
    if isinstance(post, dict):
        result["post_id"] = post.get("post_id")
        result["post_published_at"] = post.get("published_at")
        views = post.get("views_count")
        if post.get("freshness") == "fresh":
            if (
                not isinstance(views, bool)
                and isinstance(views, int)
                and views >= 0
            ):
                result["observed_post_views"] = views
                if views < minimum_views:
                    result["views_status"] = "FAIL"
                    result["views_reason"] = "x_recent_post_below_minimum_views"
                else:
                    result["views_status"] = "PASS"
                    result["views_reason"] = "minimum_x_post_views_met"
            else:
                result["views_reason"] = "x_recent_post_view_count_unavailable_non_blocking"
        else:
            result["views_reason"] = "x_recent_post_unavailable_or_stale_non_blocking"
    else:
        result["views_reason"] = "x_recent_post_unavailable_non_blocking"

    if result["views_status"] == "FAIL":
        result["status"] = "FAIL"
        result["reason"] = result["views_reason"]
    elif result["views_status"] == "PASS":
        result["status"] = "PASS"
        result["reason"] = "minimum_x_post_views_met"
    else:
        result["status"] = "NOT_CONFIGURED"
        result["reason"] = "x_attention_data_unavailable_non_blocking"
    if (
        result["status"] != "FAIL"
        and isinstance(evidence, dict)
        and evidence.get("status") == "available"
    ):
        # Reuse this one bounded scrape for the post-callout thesis instead of
        # fetching the same X profile/post again.
        result["social_evidence"] = evidence
    return result






def _filter_profile_allows_snapshot(
    connection, row, snapshot, stage, *, metric_set="main"
):
    if stage != "post-migration":
        LOGGER.warning(
            "Callout eligibility rejected unsupported stage=%s mint=%s",
            stage,
            snapshot.get("mint"),
        )
        return False
    market_cap = _number(snapshot.get("market_cap_usd"))
    maximum_market_cap = None
    decision_table = _eligibility_decision_table(metric_set)
    if metric_set == "main":
        initial_liquidity_minimum = FINAL_RUGCHECK_RETRY_FLOOR_USD
        tracker_liquidity_minimum = SOLANA_TRACKER_MIN_LIQUIDITY_USD
    else:
        initial_liquidity_minimum = TEST_ONLY_FINAL_RUGCHECK_RETRY_FLOOR_USD
        tracker_liquidity_minimum = TEST_ONLY_SOLANA_TRACKER_MIN_LIQUIDITY_USD
    rule_values = _rule_values(snapshot)
    instant_volume_ratio = _number(
        rule_values.get("volume_to_market_cap_h24")
    )
    instant_liquidity_check = _solana_tracker_exact_pool_liquidity_gate(
        snapshot, INSTANT_VOLUME_CALL_MIN_LIQUIDITY_USD
    )
    instant_volume_call = (
        instant_volume_ratio is not None
        and instant_volume_ratio > INSTANT_VOLUME_CALL_MIN_RATIO
        and instant_liquidity_check.get("status") == "PASS"
    )
    checks = {
        "verified_pump_migration": {
            "status": (
                "PASS"
                if _verified_migration_evidence(
                    snapshot,
                    _decoded_json(
                        snapshot.get("lifecycle_evidence_json")
                    ) or {},
                )[0]
                else "FAIL"
            ),
            "observed_value": (
                f"{snapshot.get('lifecycle_source')} migration event"
                if snapshot.get("lifecycle_source") == "pumpportal"
                else "awaiting_verified_migration"
            ),
        },
        "hard_market_cap_minimum": {
            "status": "NOT_CONFIGURED",
            "observed_value": market_cap,
            "required": None,
            "source": "snapshots.market_cap_usd",
            "reason": "market_cap_minimum_removed",
        },
        "hard_market_cap_maximum": {
            "status": (
                "UNSUPPORTED" if market_cap is None
                else "NOT_CONFIGURED" if maximum_market_cap is None
                else "FAIL" if market_cap > maximum_market_cap else "PASS"
            ),
            "observed_value": market_cap,
            "required": (
                {"operator": "<=", "value_usd": maximum_market_cap}
                if maximum_market_cap is not None else None
            ),
            "source": "snapshots.market_cap_usd",
            "reason": (
                "market_cap_missing" if market_cap is None
                else "market_cap_above_maximum"
                if maximum_market_cap is not None
                and market_cap > maximum_market_cap
                else "no_market_cap_maximum_configured"
                if maximum_market_cap is None
                else "configured_threshold_satisfied"
            ),
        },
    }
    mint = snapshot.get("mint")
    previous_checks = {}
    if connection is not None and snapshot.get("id") is not None:
        previous_decision = connection.execute(
            f"SELECT checks_json FROM {decision_table} "
            "WHERE snapshot_id=?",
            (snapshot["id"],),
        ).fetchone()
        previous_checks = (
            _decoded_json(previous_decision["checks_json"])
            if previous_decision is not None else {}
        )
        if not isinstance(previous_checks, dict):
            previous_checks = {}
        previous_final_liquidity = (
            previous_checks.get("final_rugcheck_liquidity")
            if isinstance(previous_checks, dict) else None
        )
        previous_final_status = (
            previous_final_liquidity.get("status")
            if isinstance(previous_final_liquidity, dict) else None
        )
        confirmation_recheck_due = (
            previous_final_status == "RETRY"
            and bool(snapshot.get("is_due_recheck"))
            and snapshot.get("recheck_reason")
            == "final_rugcheck_liquidity_confirmation"
        )
        if previous_final_status == "RETRY" and not instant_volume_call:
            previous_value = _number(
                previous_final_liquidity.get("observed_value_usd")
            )
            if (
                previous_value is None
                or previous_value < initial_liquidity_minimum
            ):
                terminal_check = {
                    **previous_final_liquidity,
                    "status": "FAIL",
                    "action": "block",
                    "reason": "initial_rugcheck_liquidity_below_retry_floor",
                    "required": {
                        "operator": ">=",
                        "value_usd": initial_liquidity_minimum,
                    },
                }
                checks["final_rugcheck_liquidity"] = terminal_check
                _persist_eligibility_decision(
                    connection, snapshot, stage, checks,
                    decision_status="INELIGIBLE",
                    metric_set=metric_set,
                )
                return False
            checks["final_rugcheck_liquidity_initial"] = {
                **previous_final_liquidity,
                "status": "PASS",
                "action": "allow_after_confirmation",
                "reason": "initial_rugcheck_liquidity_floor_passed",
                "required": {
                    "operator": ">=",
                    "value_usd": initial_liquidity_minimum,
                },
            }
            checks["final_rugcheck_liquidity"] = previous_final_liquidity
        if (
            previous_final_status == "RETRY"
            and not instant_volume_call
            and not confirmation_recheck_due
        ):
            # Wait for the scheduled confirmation instead of
            # making extra RugCheck requests on unrelated scans.
            checks["final_rugcheck_liquidity"] = previous_final_liquidity
            _persist_eligibility_decision(
                connection, snapshot, stage, checks,
                decision_status="PENDING",
                metric_set=metric_set,
            )
            return False
        if previous_final_status not in (None, "PASS", "RETRY"):
            # A failed first or confirmation reading is terminal. Later scans
            # must never turn it into a callout.
            terminal_check = {
                **previous_final_liquidity,
                "status": "FAIL",
                "action": "block",
                "reason": "final_rugcheck_liquidity_first_attempt_failed",
            }
            checks["final_rugcheck_liquidity"] = terminal_check
            _persist_eligibility_decision(
                connection, snapshot, stage, checks,
                decision_status="INELIGIBLE",
                metric_set=metric_set,
            )
            return False
    if connection is not None and isinstance(mint, str):
        excluded = connection.execute(
            "SELECT 1 FROM candidate_tracking_exclusions WHERE mint=?",
            (mint,),
        ).fetchone()
        if excluded is not None:
            checks["candidate_tracking_exclusion"] = {
                "status": "FAIL", "reason": "mint_is_explicitly_excluded"
            }
            _persist_eligibility_decision(
                connection, snapshot, stage, checks, metric_set=metric_set
            )
            return False
    pairing = _pairing_context(snapshot, snapshot.get("mint"))
    checks["exact_mint_pairing"] = {
        "status": (
            "PASS" if pairing.get("pairing_status") == "verified_exact_mint"
            else "FAIL"
        ),
        "observed_value": pairing.get("pairing_status"),
        "reason": pairing.get("pairing_reason"),
    }
    if pairing.get("pairing_status") != "verified_exact_mint":
        checks["profile"] = {"status": "NOT_EVALUATED"}
        checks["frozen_rule"] = {"status": "NOT_EVALUATED"}
        _persist_eligibility_decision(
            connection, snapshot, stage, checks, metric_set=metric_set
        )
        LOGGER.warning(
            "Hunter filter profile blocked snapshot_id=%s profile=%s "
            "status=BLOCKED pairing_status=%s checks=%s",
            snapshot.get("id"),
            _filter_profile_for_stage(stage),
            pairing.get("pairing_status", "unknown"),
            _json(checks),
        )
        return False
    checks["minimum_total_fees_paid"] = _migration_search_fee_gate(
        connection, snapshot
    )
    profile_name = _filter_profile_for_stage(stage)
    token_profile = _solana_tracker_token_profile(
        connection,
        snapshot.get("mint"),
        snapshot.get("eligibility_as_of", snapshot.get("ts")),
    )
    # X post activity is recorded as context but is not an eligibility gate.
    checks["x_account_attention_gate"] = {
        "status": "NOT_CONFIGURED",
        "reason": "x_post_rule_removed",
    }
    authority_evidence = _authority_resolution(
        connection,
        snapshot.get("mint"),
        snapshot.get("eligibility_as_of", snapshot.get("ts")),
    )
    evaluation = evaluate_profile(
        profile_name,
        _filter_profile_observation(
            row,
            snapshot,
            _tracker_fee_observation(connection, snapshot),
            authority_evidence,
            token_profile,
        ),
    )
    checks["profile"] = {
        "status": evaluation.status.value,
        "criteria": {
            name: {
                "status": result.status.value,
                "configured_value": _profile_log_value(result.configured_value),
                "observed_value": _profile_log_value(result.observed_value),
                "source_field": result.source_field,
                "reason": result.reason,
            }
            for name, result in evaluation.criteria.items()
        },
    }
    rule = _read_rule(metric_set)
    frozen_results = _mandatory_rule_checks(rule, rule_values)
    frozen_statuses = [
        result["status"] for result in frozen_results.values()
    ]
    standard_frozen_status = (
        "PASS" if all(
            status in {"PASS", "NOT_CONFIGURED", "NOT_APPLICABLE"}
            for status in frozen_statuses
        )
        else "FAIL" if "FAIL" in frozen_statuses
        else "UNSUPPORTED"
    )
    if instant_volume_call and standard_frozen_status != "PASS":
        for result in frozen_results.values():
            if result.get("status") != "PASS":
                result["standard_status"] = result["status"]
                result["status"] = "PASS"
                result["reason"] = "overridden_by_instant_volume_liquidity_rule"
    checks["instant_volume_call_gate"] = {
        "status": "PASS" if instant_volume_call else "NOT_APPLICABLE",
        "observed_volume_to_market_cap": instant_volume_ratio,
        "required_volume_to_market_cap": {
            "operator": ">", "value": INSTANT_VOLUME_CALL_MIN_RATIO,
        },
        "observed_solana_tracker_liquidity_usd": (
            instant_liquidity_check.get("observed_value_usd")
        ),
        "required_solana_tracker_liquidity_usd": {
            "operator": ">=", "value_usd":
                INSTANT_VOLUME_CALL_MIN_LIQUIDITY_USD,
        },
        "reason": (
            "instant_volume_and_liquidity_thresholds_met"
            if instant_volume_call else "instant_volume_and_liquidity_thresholds_not_met"
        ),
    }
    checks["frozen_rule"] = {
        "name": rule.get("name"),
        "volume_threshold_schedule": rule.get("volume_threshold_schedule"),
        "status": "PASS" if instant_volume_call else standard_frozen_status,
        "standard_status": standard_frozen_status,
        "override": "instant_volume_call" if instant_volume_call else None,
        "criteria": frozen_results,
    }
    checks["solana_tracker_exact_pool_liquidity_gate"] = (
        _solana_tracker_exact_pool_liquidity_gate(
            snapshot, tracker_liquidity_minimum
        )
    )
    checks["solana_tracker_risk_score_gate"] = (
        _solana_tracker_risk_score_gate(connection, snapshot)
    )
    checks["kol_wallet_holder_gate"] = _kol_wallet_holder_gate(
        connection, snapshot
    )
    previous_rug_risk_gate = previous_checks.get("rug_risk_gate")
    if (
        isinstance(previous_rug_risk_gate, dict)
        and previous_rug_risk_gate.get("status") in {"PASS", "FAIL"}
    ):
        # Rechecks for the delayed liquidity confirmation reuse the one
        # startup risk report; only the two liquidity gates may call RugCheck
        # again for this mint.
        checks["rug_risk_gate"] = previous_rug_risk_gate
    else:
        checks["rug_risk_gate"] = _rug_risk_gate(
            connection, snapshot, refresh_report=False
        )
    checks["holder_concentration_gate"] = checks["rug_risk_gate"].get(
        "holder_concentration_gate",
        {
            "status": "UNSUPPORTED",
            "reason": "holder_concentration_gate_result_missing",
            "limits_pct": CALLOUT_HOLDER_CONCENTRATION_LIMITS_PCT,
        },
    )
    holder_gate = checks["holder_concentration_gate"]
    eligible = (
        evaluation.status is OverallStatus.ELIGIBLE
        and checks["hard_market_cap_minimum"]["status"] == "NOT_CONFIGURED"
        and checks["hard_market_cap_maximum"]["status"]
        in {"PASS", "NOT_CONFIGURED"}
        and checks["minimum_total_fees_paid"]["status"] == "PASS"
        and checks["x_account_attention_gate"]["status"]
        in {"PASS", "NOT_CONFIGURED"}
        and checks["frozen_rule"]["status"] == "PASS"
        and checks["solana_tracker_exact_pool_liquidity_gate"]["status"] == "PASS"
        and checks["solana_tracker_risk_score_gate"]["status"] == "PASS"
        and checks["kol_wallet_holder_gate"]["status"] == "PASS"
        and checks["rug_risk_gate"]["status"] == "PASS"
        and _holder_concentration_gate_allows_callout(holder_gate)
    )
    eligibility_evidence_pending = (
        checks["solana_tracker_risk_score_gate"]["status"] == "DEFER"
        or checks["kol_wallet_holder_gate"]["status"] == "DEFER"
        or checks["rug_risk_gate"]["status"] == "UNSUPPORTED"
    )
    _persist_eligibility_decision(
        connection,
        snapshot,
        stage,
        checks,
        decision_status=(
            "PENDING"
            if eligibility_evidence_pending
            and not _explicit_eligibility_failures(checks)
            else None
        ),
        metric_set=metric_set,
    )
    if not eligible:
        decision_status = (
            "DEFERRED" if eligibility_evidence_pending else
            "INELIGIBLE" if evaluation.status is OverallStatus.INELIGIBLE
            else "BLOCKED"
        )
        LOGGER.warning(
            "Hunter filter profile blocked snapshot_id=%s profile=%s "
            "status=%s checks=%s frozen_rule_checks=%s criteria=%s",
            snapshot.get("id"),
            _filter_profile_for_stage(stage),
            decision_status,
            _json(checks["profile"].get("criteria", {})),
            _json(checks["frozen_rule"].get("criteria", {})),
            _json(checks),
        )
        return False
    return True


def _migration_search_fee_gate(connection, snapshot):
    signature = snapshot.get("lifecycle_migration_signature")
    mint = snapshot.get("mint")
    decision_time = _profile_time(snapshot.get("ts"))
    if (
        not isinstance(signature, str)
        or not signature
        or not isinstance(mint, str)
        or decision_time is None
    ):
        return {
            "status": "UNSUPPORTED",
            "reason": "verified_pumpportal_migration_search_missing",
        }
    row = connection.execute(
        """SELECT j.search_status,j.search_fee_total,
                  j.search_data_received_at
        FROM migration_enrichment_jobs j
        JOIN pumpportal_migration_event_inbox pp
          ON pp.event_id=j.event_id AND pp.signature=?
        WHERE j.mint=? AND datetime(j.event_received_at)<=datetime(?)
        ORDER BY datetime(j.event_received_at) DESC,j.event_id DESC
        LIMIT 1""",
        (signature, mint, decision_time.isoformat()),
    ).fetchone()
    if row is None:
        return {
            "status": "UNSUPPORTED",
            "reason": "verified_pumpportal_migration_search_missing",
        }
    fee_total = _number(row["search_fee_total"])
    observed_at = _profile_time(row["search_data_received_at"])
    if (
        observed_at is None
        or observed_at > decision_time
        or row["search_status"] not in {"complete", "rejected"}
    ):
        return {
            "status": "UNSUPPORTED",
            "observed_value_sol": fee_total,
            "required_minimum_sol": MIN_TOTAL_FEES_PAID_SOL,
            "reason": "solana_tracker_search_evidence_missing_or_not_as_of",
        }
    return {
        # The inbox status is a downstream migration outcome and can be
        # rejected for unrelated gates (for example final RugCheck liquidity).
        # Evaluate only the exact-mint fee-search evidence here.
        "status": (
            "PASS" if fee_total is not None
            and fee_total >= MIN_TOTAL_FEES_PAID_SOL
            else "FAIL" if fee_total is not None
            and fee_total < MIN_TOTAL_FEES_PAID_SOL
            else "UNSUPPORTED"
        ),
        "observed_value_sol": fee_total,
        "required_minimum_sol": MIN_TOTAL_FEES_PAID_SOL,
        "source": "Solana Tracker exact-mint GET /search fees.total",
        "observed_at": row["search_data_received_at"],
        "reason": (
            "total_fees_paid_at_or_above_minimum"
            if fee_total is not None
            and fee_total >= MIN_TOTAL_FEES_PAID_SOL
            else "total_fees_paid_below_minimum"
            if fee_total is not None
            and fee_total < MIN_TOTAL_FEES_PAID_SOL
            else "total_fees_paid_missing_or_invalid"
        ),
    }






def _directional_group(name, signals, *, source_conflicts=()):
    bullish = []
    bearish = []
    neutral = []
    unknown = []
    details = []
    for label, value, direction in signals:
        if direction is None:
            unknown.append(label)
            continue
        details.append(f"{label}={value:.4g}")
        if direction > 0:
            bullish.append(label)
        elif direction < 0:
            bearish.append(label)
        else:
            neutral.append(label)

    if source_conflicts:
        state = "conflicting_data"
    elif bullish and bearish:
        state = "mixed"
    elif bullish:
        state = "bullish_support"
    elif bearish:
        state = "bearish_counterevidence"
    elif neutral:
        state = "neutral"
    else:
        state = "unknown"
    return {
        "name": name,
        "state": state,
        "bullish_observations": bullish,
        "bearish_observations": bearish,
        "neutral_observations": neutral,
        "unknown_observations": unknown,
        "observed_values": details,
        "source_conflicts": list(source_conflicts),
    }


def _directional_assessment(metrics, security=None, kol=None, bundler=None):
    groups = []
    source_conflicts = []
    momentum = []
    for window in ("m1", "m5", "h1", "h6", "h24"):
        calculated_name = f"price_return_{window}_pct"
        provider_name = f"price_change_{window}_pct"
        calculated = _number(metrics.get(calculated_name))
        provider = _number(metrics.get(provider_name))
        if (
            calculated is not None
            and provider is not None
            and calculated * provider < 0
        ):
            source_conflicts.append(
                f"{calculated_name}={calculated:.4g}% conflicts with "
                f"{provider_name}={provider:.4g}%"
            )
        value = calculated if calculated is not None else provider
        label = calculated_name if calculated is not None else provider_name
        direction = (
            1 if value > 0 else -1 if value < 0 else 0
        ) if value is not None else None
        momentum.append((label, value, direction))
    groups.append(
        _directional_group(
            "price_momentum",
            momentum,
            source_conflicts=source_conflicts,
        )
    )

    for group_name, field_prefixes, windows in (
        (
            "trade_pressure",
            ("buys", "sells"),
            ("h1", "h6", "h24"),
        ),
        (
            "unique_trader_pressure",
            ("gt_buyers", "gt_sellers"),
            ("m5", "h1", "h6", "h24"),
        ),
    ):
        signals = []
        for window in windows:
            buyer_name = f"{field_prefixes[0]}_{window}"
            seller_name = f"{field_prefixes[1]}_{window}"
            buyers = metrics.get(buyer_name)
            sellers = metrics.get(seller_name)
            valid_counts = all(
                isinstance(value, int)
                and not isinstance(value, bool)
                and value >= 0
                for value in (buyers, sellers)
            )
            if not valid_counts:
                signals.append((f"{window}_buy_vs_sell", None, None))
                continue
            direction = (
                1 if buyers > sellers else -1 if buyers < sellers else 0
            )
            signals.append(
                (
                    f"{window} buys-sells ({buyers}-{sellers})",
                    float(buyers - sellers),
                    direction,
                )
            )
        groups.append(_directional_group(group_name, signals))

    volume_acceleration = []
    for name in (
        "volume_acceleration_m5_vs_h1",
        "volume_acceleration_h1_vs_h6",
        "volume_acceleration_h6_vs_h24",
    ):
        value = _number(metrics.get(name))
        direction = (
            1 if value > 1 else -1 if value < 1 else 0
        ) if value is not None else None
        volume_acceleration.append((name, value, direction))
    groups.append(_directional_group("volume_acceleration", volume_acceleration))

    liquidity_trend = []
    for window in ("m5", "h1", "h6", "h24"):
        name = f"liquidity_change_{window}_pct"
        value = _number(metrics.get(name))
        direction = (
            1 if value > 0 else -1 if value < 0 else 0
        ) if value is not None else None
        liquidity_trend.append((name, value, direction))
    groups.append(_directional_group("liquidity_trend", liquidity_trend))

    drawdown = []
    for window in ("m5", "h1", "h6", "h24"):
        name = f"max_drawdown_{window}_pct"
        value = _number(metrics.get(name))
        if value is not None and value < 0:
            value = None
        direction = (
            -1 if value > 0 else 0
        ) if value is not None else None
        drawdown.append((name, value, direction))
    groups.append(_directional_group("observed_drawdown", drawdown))

    abnormal_jump = metrics.get("abnormal_price_jump_m5")
    if isinstance(abnormal_jump, bool):
        jump_value = int(abnormal_jump)
    elif isinstance(abnormal_jump, int) and abnormal_jump in (0, 1):
        jump_value = abnormal_jump
    else:
        jump_value = None
    groups.append(_directional_group(
        "market_anomaly_risk",
        [(
            "abnormal_price_jump_m5",
            float(jump_value) if jump_value is not None else None,
            -1 if jump_value == 1 else 0 if jump_value == 0 else None,
        )],
    ))

    security = security if isinstance(security, dict) else {}
    security_signals = []
    rugged = security.get("rugged")
    if isinstance(rugged, bool):
        rugged = int(rugged)
    if isinstance(rugged, int) and rugged in (0, 1):
        security_signals.append((
            "RugCheck.rugged",
            float(rugged),
            -1 if rugged else 0,
        ))
    else:
        security_signals.append(("RugCheck.rugged", None, None))
    for field in ("danger_risk_count", "warn_risk_count"):
        count = security.get(field)
        valid_count = (
            isinstance(count, int)
            and not isinstance(count, bool)
            and count >= 0
        )
        security_signals.append((
            f"RugCheck.{field}",
            float(count) if valid_count else None,
            -1 if valid_count and count > 0
            else 0 if valid_count else None,
        ))
    groups.append(_directional_group("security_provider_risk", security_signals))

    kol = kol if isinstance(kol, dict) else {}
    kol_count = kol.get("distinct_buyer_count")
    kol_band = kol_wallet_confidence_band(kol_count)
    kol_direction = {
        "high": 1,
        "normal": 0,
        "low": -1,
    }.get(kol_band)
    groups.append(_directional_group("tracked_kol_wallet_buys_24h", [(
        f"pro_buy_confidence={kol_band}; distinct_wallets={kol_count}",
        float(kol_count) if kol_direction is not None else None,
        kol_direction,
    )]))

    bundler = bundler if isinstance(bundler, dict) else {}
    percentage = bundler.get("total_percentage")
    valid_percentage = (
        isinstance(percentage, (int, float))
        and not isinstance(percentage, bool)
        and math.isfinite(percentage)
        and 0 <= percentage <= 100
        and bundler.get("status") == "observed"
    )
    if not valid_percentage:
        bundler_direction = None
        bundler_label = "unknown"
    elif percentage == 0:
        bundler_direction = 0
        bundler_label = "none"
    elif percentage <= 20:
        bundler_direction = 1
        bundler_label = "safe"
    elif percentage <= 30:
        bundler_direction = -1
        bundler_label = "moderate"
    elif percentage > 30:
        bundler_direction = -1
        bundler_label = "high"
    else:
        bundler_direction = None
        bundler_label = "uncategorized_boundary"
    bundler["risk_band"] = bundler_label
    groups.append(_directional_group("solana_tracker_bundler_supply_risk", [(
        f"total_supply_percentage={percentage}",
        float(percentage) if valid_percentage else None,
        bundler_direction,
    )]))

    counts = {
        "bullish_groups": sum(
            group["state"] == "bullish_support" for group in groups
        ),
        "bearish_groups": sum(
            group["state"] == "bearish_counterevidence" for group in groups
        ),
        "mixed_groups": sum(group["state"] == "mixed" for group in groups),
        "conflicting_data_groups": sum(
            group["state"] == "conflicting_data" for group in groups
        ),
        "neutral_groups": sum(group["state"] == "neutral" for group in groups),
        "unknown_groups": sum(group["state"] == "unknown" for group in groups),
    }
    bullish = counts["bullish_groups"]
    bearish = counts["bearish_groups"]
    if bullish > bearish:
        label = "bullish_leaning"
    elif bearish > bullish:
        label = "bearish_leaning"
    elif bullish or bearish or counts["mixed_groups"]:
        label = "mixed"
    elif counts["conflicting_data_groups"]:
        label = "insufficient_evidence"
    elif counts["neutral_groups"]:
        label = "neutral"
    else:
        label = "insufficient_evidence"
    return {
        "label": label,
        "counts": counts,
        "groups": groups,
        "interpretation": (
            "Qualitative, equally counted signal groups; not a calibrated "
            "probability, price prediction, or trading instruction."
        ),
    }


def _volume_to_market_cap_preference(metrics, *, market_data_fresh):
    ratio = (
        _number(metrics.get("volume_to_market_cap_h24"))
        if market_data_fresh
        else None
    )
    return {
        "metric": "volume_to_market_cap_h24",
        "threshold": CALLOUT_HIGH_VOLUME_TO_MARKET_CAP_PREFERENCE,
        "status": (
            "high_preference"
            if ratio is not None
            and ratio >= CALLOUT_HIGH_VOLUME_TO_MARKET_CAP_PREFERENCE
            else "standard" if ratio is not None else "unavailable"
        ),
        "ratio": ratio,
        "compulsory": False,
    }


def _assessment(analysis, narrative_analysis):
    metrics = analysis["metrics"]
    coverage = analysis["coverage"]
    snapshot = analysis.get("snapshot", {})
    pairing_context = analysis.get("pairing_context")
    pairing_context = pairing_context if isinstance(pairing_context, dict) else {}
    market_source_time = _market_source_time(snapshot.get("market_source_ts"))
    analysis_time = _profile_time(analysis.get("as_of"))
    market_age = (
        analysis_time - market_source_time
        if market_source_time is not None and analysis_time is not None
        else None
    )
    market_data_fresh = (
        market_age is not None
        and timedelta(0) <= market_age <= MAX_MARKET_EVIDENCE_AGE
    )
    directional_metrics = metrics if market_data_fresh else {}
    security = analysis.get("security_observation") or {}
    security_status = coverage.get(
        "security_observation_status", "not_observed"
    )
    security_for_tally = (
        security
        if security_status in {"observed", "partial"}
        and security.get("report_semantic_status") in {"valid", "partial"}
        and security.get("report_freshness_status") not in {"invalid", "future"}
        else {}
    )
    kol_observation = analysis.get("kol_wallet_observation", {})
    bundler_observation = analysis.get("bundler_observation", {})
    directional = _directional_assessment(
        directional_metrics, security_for_tally,
        kol_observation, bundler_observation,
    )
    directional["market_data_status"] = (
        "fresh" if market_data_fresh else "stale_or_unknown"
    )
    supporting = []
    conflicting = []
    unavailable = []
    for group in directional["groups"]:
        detail = ", ".join(group["observed_values"])
        text = f"{group['name']}: {detail}" if detail else group["name"]
        if group["state"] == "bullish_support":
            supporting.append(text)
        elif group["state"] in {"bearish_counterevidence", "mixed"}:
            conflicting.append(text)
        elif group["state"] in {"unknown", "conflicting_data"}:
            unavailable.append(
                f"{group['name']} is {group['state']}; "
                + "; ".join(
                    group["source_conflicts"] or group["unknown_observations"]
                    or ["no valid observation"]
                )
            )
    if not market_data_fresh:
        unavailable.append(
            "Market evidence is stale or lacks a valid source timestamp; "
            "directional market metrics do not vote."
        )
    rug_risks = []
    market_risks = []
    divergence = directional_metrics.get("price_volume_divergence_h1")
    if isinstance(divergence, int) and not isinstance(divergence, bool) and divergence == 1:
        market_risks.append(
            "One-hour price/volume divergence observed; its direction is "
            "not encoded by this boolean metric."
        )
    abnormal_jump = directional_metrics.get("abnormal_price_jump_m5")
    if (
        isinstance(abnormal_jump, int)
        and not isinstance(abnormal_jump, bool)
        and abnormal_jump == 1
    ):
        market_risks.append(
            "The observed five-minute price move met the configured "
            "abnormal-jump threshold."
        )
    volatility_values = [
        (f"price_volatility_{window}_pct", _number(
            directional_metrics.get(f"price_volatility_{window}_pct")
        ))
        for window in ("m5", "h1", "h6", "h24")
    ]
    volatility_text = [
        f"{name}={value:.4g}%"
        for name, value in volatility_values
        if value is not None and value >= 0
    ]
    if volatility_text:
        market_risks.append(
            "Observed volatility (no universal risk threshold applied): "
            + ", ".join(volatility_text)
        )

    security_freshness = coverage.get(
        "security_observation_freshness_status", "unknown"
    )
    security_fields = (
        "score", "score_normalised", "rugged", "creator",
        "creator_balance_pct", "creator_tokens_count", "total_holders",
        "total_market_liquidity", "total_lp_providers", "graph_insiders",
        "insider_holders_in_top20", "pool_held_pct", "top1_nonpool_pct",
        "top5_nonpool_pct", "top10_nonpool_pct", "danger_risk_count",
        "warn_risk_count", "launchpad", "mint_authority_active",
        "freeze_authority_active",
    )
    security_evidence = {
        "source": "RugCheck",
        "status": security_status,
        "freshness_status": security_freshness,
        "observed_at": security.get("observed_at"),
        "source_timestamp": security.get("source_timestamp"),
        "source_timestamp_field": security.get("source_timestamp_field"),
        "http_status": security.get("http_status"),
        "report_parse_status": security.get("report_parse_status"),
        "report_semantic_status": security.get("report_semantic_status"),
        "report_freshness_status": security.get("report_freshness_status"),
        "report_json_present": security.get("report_json_present"),
        "report_storage": (
            "Raw response remains in security_observations.report_json; "
            "callout includes selected parsed evidence, not a duplicate report."
        ),
        "fields": {field: security.get(field) for field in security_fields},
        "risks": _decoded_json(security.get("risks_json")),
        "top_holders": _decoded_json(security.get("top_holders_json")),
        "lp_lock_evidence": _decoded_json(
            security.get("lp_lock_evidence_json")
        ),
        "authority_evidence": security.get("authority_evidence"),
        "authority_history": security.get("authority_history"),
        "interpretation": (
            "RugCheck values are trusted provider-reported evidence, not "
            "independent proof of on-chain truth or safety."
        ),
    }
    security_evidence = _json_safe(security_evidence)
    lp_lock_observations = []
    lp_evidence_payload = security.get("lp_lock_evidence_json")
    try:
        lp_evidence = (
            json.loads(lp_evidence_payload)
            if isinstance(lp_evidence_payload, str)
            else lp_evidence_payload
        )
    except (TypeError, json.JSONDecodeError):
        lp_evidence = None
    if (
        security_status in {"observed", "partial"}
        and security.get("report_semantic_status") in {"valid", "partial"}
        and isinstance(lp_evidence, dict)
        and lp_evidence.get("source") == "rugcheck_v1_report"
        and lp_evidence.get("evidence_class")
        == "provider_claim_not_independently_verified"
        and lp_evidence.get("token_mint") == analysis.get("mint")
        and isinstance(lp_evidence.get("markets"), list)
    ):
        freshness = lp_evidence.get("currentness_status")
        if freshness not in {
            "unbounded_age", "insufficient_timestamp",
            "invalid_or_future_timestamp",
        }:
            freshness = "unknown"
        for market in lp_evidence["markets"]:
            if (
                not isinstance(market, dict)
                or market.get("token_mint") != analysis.get("mint")
            ):
                continue
            pool = market.get("pool_address")
            pool = pool if is_solana_public_key(pool) else "unknown"
            pool_attribution = market.get(
                "pool_attribution_status", "unknown"
            )
            if pool_attribution not in {
                "matches_hunter_observed_pool",
                "not_found_in_hunter_observed_pool_history",
                "not_cross_checked",
            }:
                pool_attribution = "unknown"
            lp_percentage = market.get("lp_locked_pct")
            percentage = (
                lp_percentage.get("value")
                if isinstance(lp_percentage, dict) else None
            )
            percentage_valid = (
                market.get("lock_percentage_status") == "available"
                and isinstance(percentage, (int, float))
                and not isinstance(percentage, bool)
                and math.isfinite(percentage)
                and percentage >= 0
            )
            lock_status = market.get("lock_status", "unknown")
            if percentage_valid:
                field_caveat = (
                    f" RugCheck LP fields are also marked {lock_status}; "
                    "the raw provider value is shown, not interpreted."
                    if lock_status in {"conflicting", "invalid"}
                    else ""
                )
                lp_lock_observations.append(
                    f"RugCheck reports lpLockedPct: {percentage:g} "
                    f"for pool `{pool}` "
                    f"(unverified provider claim; pool attribution: "
                    f"{pool_attribution}; report currentness: {freshness}; "
                    "field scale, denominator, and formula are undocumented). "
                    "This does not prove custody or a withdrawal restriction."
                    f"{field_caveat}"
                )
            elif (
                market.get("lock_amount_status") == "available"
                and isinstance(market.get("lp_locked"), dict)
                and isinstance(market["lp_locked"].get("value"), (int, float))
                and not isinstance(market["lp_locked"].get("value"), bool)
                and math.isfinite(market["lp_locked"]["value"])
                and market["lp_locked"]["value"] > 0
                and market.get("lock_percentage_status") in {"missing", "null"}
            ):
                amount = market["lp_locked"]["value"]
                lp_lock_observations.append(
                    f"RugCheck reports lpLocked: {amount:g} "
                    f"(unit/decimals unverified) for pool `{pool}` "
                    f"(unverified provider claim; pool attribution: "
                    f"{pool_attribution}; report currentness: {freshness}). "
                    "This does not establish a locked amount, custody, "
                    "or a withdrawal restriction."
                )
            else:
                percentage_status = market.get(
                    "lock_percentage_status", "unknown"
                )
                if percentage_status == "available":
                    percentage_status = "invalid"
                lp_lock_observations.append(
                    f"RugCheck lpLockedPct for pool `{pool}` is "
                    f"{percentage_status}; no numeric value is presented "
                    f"(pool attribution: {pool_attribution}; report "
                    f"currentness: {freshness})."
                )
    if security_freshness in {"missing", "null", "unknown", "not_observed"}:
        unavailable.append(
            "RugCheck report timestamp semantics are unavailable; no maximum-age claim is made"
        )
    if security_status not in {"observed", "partial"}:
        rug_risks.append(
            f"security observation {security_status}; this is unknown, not a safety finding"
        )
    else:
        value = security.get("rugged")
        if value is True or value == 1:
            rug_risks.append("RugCheck rugged flag: observed")
        elif value is False or value == 0:
            rug_risks.append("RugCheck rugged flag: not set in this observation")
        else:
            unavailable.append("RugCheck rugged flag unavailable")
        danger = security.get("danger_risk_count")
        if isinstance(danger, int):
            if danger > 0:
                rug_risks.append(
                    f"RugCheck provider-labeled 'danger' finding count: {danger}"
                )
            else:
                rug_risks.append(
                    "RugCheck provider-labeled 'danger' finding count: 0 reported"
                )
        else:
            unavailable.append("RugCheck provider-labeled 'danger' finding count unavailable")

    authority = security.get("authority_evidence")
    authority_fields = authority.get("fields", {}) if isinstance(authority, dict) else {}
    for field, label in (
        ("mint_authority", "mint authority"),
        ("freeze_authority", "freeze authority"),
    ):
        evidence = authority_fields.get(field, {})
        status = evidence.get("status")
        if status == "conflicting":
            rug_risks.append(
                f"{label}: conflicting direct/RugCheck claims; unresolved"
            )
        elif (
            status in {"present", "absent"}
            and evidence.get("current_status") == status
            and evidence.get("freshness_status") == "fresh"
        ):
            direct = evidence.get("direct_claim")
            rug_risks.append(
                f"{label}: {status} in direct on-chain account at slot "
                f"{direct.get('slot') if isinstance(direct, dict) else 'unknown'}"
            )
        elif status in {"present", "absent"}:
            rug_risks.append(
                f"{label}: last direct observation was {status}, but is "
                f"{evidence.get('freshness_status', 'not current')}; not treated as current"
            )
        else:
            provider_claim = evidence.get("rugcheck_claim")
            provider_status = (
                provider_claim.get("status")
                if isinstance(provider_claim, dict) else None
            )
            if provider_status in {
                "provider_reported_present", "provider_reported_absent"
            }:
                claim_text = (
                    "present" if provider_status == "provider_reported_present"
                    else "absent"
                )
                unavailable.append(
                    f"{label}: RugCheck reports {claim_text} "
                    f"({evidence.get('provider_freshness_status', 'freshness unknown')}), "
                    "but no on-chain conclusion is established"
                )
            else:
                unavailable.append(f"{label}: {status or 'unknown'}")

    for group, state in coverage.get("groups", {}).items():
        if state.get("status") not in {"complete", "observed"}:
            unavailable.append(
                f"{group} coverage: {state.get('status', 'unknown')}"
            )

    return {
        "pairing_context": pairing_context,
        "pro_buyer_observation": analysis.get("pro_buyer_observation", {
            "qualified_wallet_count": None,
            "source": None,
            "observed_at": None,
            "status": "unavailable_no_wallet_trade_observations",
        }),
        "kol_wallet_observation": kol_observation,
        "bundler_observation": bundler_observation,
        "market_preference": _volume_to_market_cap_preference(
            metrics, market_data_fresh=market_data_fresh
        ),
        "market_provenance": {
            "source": snapshot.get("market_source"),
            "source_timestamp": snapshot.get("market_source_ts"),
            "as_of": analysis.get("as_of"),
            "data_freshness": (
                "fresh" if market_data_fresh else "stale_or_unknown"
            ),
            "metric_scope": pairing_context.get("metric_scope", {}),
        },
        "directional_confidence": directional,
        "metric_observations": _metric_observations(metrics, coverage),
        "security_evidence": security_evidence,
        "supporting_evidence": supporting,
        "conflicting_evidence": conflicting,
        "market_risk_observations": market_risks,
        "rug_risk_observations": rug_risks,
        "lp_lock_observations": lp_lock_observations,
        "coverage_caveats": unavailable,
        "metric_coverage": coverage.get("groups", {}),
        "collection_coverage": coverage.get("collection_status", {}),
        "narrative_analysis": narrative_analysis,
        "interpretation": (
            "Directional evidence is summarized as equally counted groups; "
            "the label is not a calibrated probability. Missing or conflicting "
            "measurements do not vote. Security observations remain separate; "
            "no safety verdict, predicted ceiling, or trading instruction is "
            "provided."
        ),
    }


def _snapshot_features(connection, row):
    snapshot = dict(row)
    thesis = build_candidate_thesis(
        connection,
        snapshot["mint"],
        snapshot_id=snapshot["id"],
        evidence_as_of=snapshot.get("eligibility_as_of", snapshot["ts"]),
    )
    analysis = thesis["token_analysis"]
    narrative_analysis = thesis["narrative_analysis"]
    assessment = _assessment(analysis, narrative_analysis)
    lifecycle_evidence = _decoded_json(
        snapshot.get("lifecycle_evidence_json")
    )
    assessment["lifecycle_evidence"] = _json_safe({
        "launchpad": snapshot.get("lifecycle_launchpad"),
        "mint": snapshot.get("lifecycle_mint"),
        "status": snapshot.get("lifecycle_status"),
        "source": snapshot.get("lifecycle_source"),
        "observed_at": snapshot.get("lifecycle_observed_at"),
        "migration_signature": snapshot.get("lifecycle_migration_signature"),
        "destination_pool": snapshot.get("lifecycle_destination_pool"),
        "verified_pump_migration": _stage(snapshot) == "post-migration",
        "evidence": lifecycle_evidence,
    })
    security_observation = analysis.get("security_observation")
    if isinstance(security_observation, dict):
        security_observation = dict(security_observation)
        security_observation.pop("lp_lock_evidence_json", None)
    token_profile = analysis.get("token_profile", {})
    token_profile = token_profile if isinstance(token_profile, dict) else {}
    profile_as_of = snapshot.get("eligibility_as_of", snapshot["ts"])
    current_token_profile = _solana_tracker_token_profile(
        connection, snapshot["mint"], profile_as_of
    )
    if isinstance(current_token_profile, dict):
        # A Solana Tracker profile may arrive after the market snapshot. Use
        # the latest exact-mint profile available at the callout decision time,
        # keeping prior non-empty metadata as a fallback if a later response
        # omitted a field.
        token_profile = {
            **token_profile,
            **current_token_profile,
            **{
                field: token_profile.get(field)
                for field in ("name", "symbol", "image_url")
                if not current_token_profile.get(field)
                and token_profile.get(field)
            },
        }
    market_pair = _decoded_json(snapshot.get("raw_json"))
    market_pair = market_pair if isinstance(market_pair, dict) else {}
    base_pair_token = market_pair.get("baseToken")
    quote_pair_token = market_pair.get("quoteToken")
    base_pair_token = base_pair_token if isinstance(base_pair_token, dict) else {}
    quote_pair_token = quote_pair_token if isinstance(quote_pair_token, dict) else {}
    features = {
        "snapshot": {
            **{
                key: _row_value(snapshot, key)
                for key in (
                    "id", "ts", "dex_id", "pair_address",
                    "target_token_mint", "base_token_mint",
                    "base_token_symbol", "quote_token_mint",
                    "quote_token_symbol", "quote_asset",
                    "target_token_side", "pairing_status",
                    "pair_created_at_ms",
                    "market_cap_usd", "fdv_usd", "price_usd",
                    "liquidity_usd", "market_source", "market_source_ts",
                    "market_data_status",
                    "lifecycle_launchpad", "lifecycle_mint",
                    "lifecycle_status", "lifecycle_source",
                    "lifecycle_observed_at", "lifecycle_migration_signature",
                    "lifecycle_destination_pool",
                )
            },
            "base_token_name": base_pair_token.get("name"),
            "quote_token_name": quote_pair_token.get("name"),
            "lifecycle_evidence": lifecycle_evidence,
            "pairing_context": analysis.get("pairing_context", {}),
            # Preserve the legacy payload key without forwarding the
            # ambiguous historical snapshots.mcap value.
            "mcap": snapshot.get("market_cap_usd"),
        },
        "metrics": analysis.get("metrics", {}),
        "security_observation": security_observation,
        "token_profile": token_profile,
        "coverage": analysis.get("coverage", {}),
        "narrative_analysis": narrative_analysis,
        "eligibility_rules": {
            "verified_pump_fun_migration_required": True,
            "market_cap_usd_minimum": None,
            "market_cap_usd_maximum": None,
            "token_age_is_eligibility_gate": False,
            "risk_fees_total_sol_minimum": MIN_TOTAL_FEES_PAID_SOL,
            "minimum_total_fees_paid_sol": MIN_TOTAL_FEES_PAID_SOL,
            "minimum_total_fees_paid_source":
                "Solana Tracker exact-mint GET /search fees.total",
            "at_least_one_social_link_required": False,
            "social_links_source": "Solana Tracker exact-mint token.strictSocials",
            "mint_authority_must_be_verified_absent": True,
            "freeze_authority_must_be_verified_absent": True,
        },
        "social_links": _social_links_before(
            connection,
            snapshot["mint"],
            snapshot.get("eligibility_as_of", snapshot["ts"]),
        ),
    }
    return features, assessment


def _create_test_only_callout(
    connection, row, snapshot, stage, timing, test_checks
):
    features, assessment = _snapshot_features(connection, row)
    assessment["metric_set"] = TEST_ONLY_METRIC_SET_LABEL
    assessment["pre_dispatch_timing"] = timing
    assessment["test_only_metric_checks"] = _json_safe(test_checks)
    assessment["social_analysis"] = {
        "role": "not_requested_for_test_only_callout",
        "eligibility_effect": "none",
        "status": "not_applicable",
    }
    now = _now()
    if not _callout_has_confirmed_rugcheck_liquidity(
        connection,
        {"mint": snapshot["mint"], "snapshot_id": snapshot["id"]},
        metric_set="test_only",
    ):
        return 0

    def persist_test_only_callout():
        return connection.execute(
            """INSERT OR IGNORE INTO test_only_callouts
            (mint,stage,snapshot_id,callout_ts,entry_mcap,entry_price,
             entry_liquidity_usd,pair_address,dex_id,decision_features_json,
             assessment_json,narrative_status,delivery_status,
             access_mention_status,created_at,updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,'pending','queued','pending',?,?)""",
            (
                snapshot["mint"], stage, snapshot["id"], snapshot["ts"],
                snapshot.get("market_cap_usd"), snapshot.get("price_usd"),
                snapshot.get("liquidity_usd"), snapshot.get("pair_address"),
                snapshot.get("dex_id"), _json(features), _json(assessment),
                now, now,
            ),
        )

    cursor, _ = run_write_transaction(
        connection,
        "persist_test_only_callout",
        persist_test_only_callout,
        component="callout_scan",
    )
    if cursor.rowcount:
        LOGGER.info(
            "TEST ONLY callout queued mint=%s snapshot_id=%s channel_pending=true",
            snapshot["mint"], snapshot["id"],
        )
    return cursor.rowcount


def _social_links_before(connection, mint, as_of):
    exists = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='social_observations'"
    ).fetchone()
    if exists is None:
        return []
    urls = []
    rows = connection.execute(
        """SELECT source_links_json FROM social_observations
        WHERE mint=? AND datetime(observed_at)<=datetime(?)
        ORDER BY observed_at DESC,id DESC LIMIT 20""",
        (mint, as_of),
    )
    for (payload,) in rows:
        try:
            links = json.loads(payload) if payload else []
        except (TypeError, json.JSONDecodeError):
            continue
        if not isinstance(links, list):
            continue
        for item in links:
            url = item if isinstance(item, str) else (
                item.get("url") if isinstance(item, dict) else None
            )
            if not isinstance(url, str):
                continue
            parsed = urlparse(url)
            if (
                parsed.scheme == "https"
                and parsed.hostname in {"x.com", "www.x.com", "twitter.com", "www.twitter.com"}
                and url not in urls
            ):
                urls.append(url)
                if len(urls) == 3:
                    return urls
    return urls


def _collect_callout_x_social_evidence(connection, mint, as_of):
    profile_started = time.perf_counter()
    try:
        profile = _solana_tracker_token_profile(connection, mint, as_of)
    except Exception as error:
        result = {
            "status": "unavailable",
            "source_url": None,
            "observed_at": _now(),
            "posts": [],
            "extraction_method": None,
            "failure_reason": f"solana_tracker_profile_{type(error).__name__}",
            "elapsed_ms": 0.0,
            "tracker_profile_observed_at": None,
            "tracker_profile_freshness": "unknown",
            "tracker_profile_elapsed_ms": round(
                (time.perf_counter() - profile_started) * 1000, 1
            ),
        }
        LOGGER.warning(
            "Solana Tracker X-link lookup unavailable mint=%s error_type=%s.",
            mint,
            type(error).__name__,
        )
        return result
    profile_elapsed_ms = round(
        (time.perf_counter() - profile_started) * 1000, 1
    )
    unavailable = {
        "status": "unavailable",
        "source_url": None,
        "observed_at": _now(),
        "posts": [],
        "extraction_method": None,
        "failure_reason": "solana_tracker_x_link_unavailable",
        "elapsed_ms": 0.0,
        "tracker_profile_observed_at": profile.get("observed_at"),
        "tracker_profile_freshness": profile.get("freshness", "unknown"),
        "tracker_profile_elapsed_ms": profile_elapsed_ms,
    }
    if profile.get("status") != "available":
        LOGGER.info(
            "X social extraction skipped mint=%s reason=solana_tracker_profile_%s.",
            mint,
            profile.get("status", "unknown"),
        )
        return unavailable
    if profile.get("freshness") != "fresh":
        unavailable["failure_reason"] = "solana_tracker_profile_stale_or_unknown"
        LOGGER.info(
            "X social extraction skipped mint=%s reason=%s.",
            mint,
            unavailable["failure_reason"],
        )
        return unavailable
    source_url = None
    for link in profile.get("social_links", []):
        if not isinstance(link, dict) or not isinstance(link.get("url"), str):
            continue
        host = (urlparse(link["url"]).hostname or "").lower().removeprefix("www.")
        if host in {"x.com", "twitter.com"}:
            source_url = link["url"]
            break
    if source_url is None:
        unavailable["failure_reason"] = "solana_tracker_x_link_missing"
        LOGGER.info(
            "X social extraction skipped mint=%s reason=%s.",
            mint,
            unavailable["failure_reason"],
        )
        return unavailable
    try:
        result = scrape_x_evidence(source_url)
    except Exception as error:
        result = {
            **unavailable,
            "source_url": source_url,
            "failure_reason": f"scraper_{type(error).__name__}",
        }
    result["tracker_profile_observed_at"] = profile.get("observed_at")
    result["tracker_profile_freshness"] = profile.get("freshness")
    result["tracker_profile_elapsed_ms"] = profile_elapsed_ms
    if result.get("status") != "available":
        LOGGER.warning(
            "X social extraction unavailable mint=%s reason=%s elapsed_ms=%s.",
            mint,
            result.get("failure_reason", "unknown"),
            result.get("elapsed_ms", 0),
        )
    else:
        LOGGER.info(
            "X social extraction completed mint=%s posts=%s "
            "profile_description=%s elapsed_ms=%s.",
            mint,
            len(result.get("posts", [])),
            result.get("x_profile", {}).get("status", "unavailable"),
            result.get("elapsed_ms", 0),
        )
    return result


def _open_database():
    if not DB_PATH.is_file():
        raise FileNotFoundError(f"Hunter database not found: {DB_PATH}")
    connection = connect_hunter_database(
        DB_PATH, validate_schema=runtime_schema_is_bootstrapped()
    )
    connection.row_factory = sqlite3.Row
    return connection


def initialize_callouts():
    connection = connect_hunter_database(DB_PATH, validate_schema=False)
    try:
        available_tables = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        if not {"snapshots", "candidates"}.issubset(available_tables):
            raise RuntimeError(
                "Hunter database must have initialized snapshots and candidates tables."
            )
        with coordinate_database_writes(
            connection,
            component="callout_schema",
            operation="initialize_callout_schema",
        ):
            initialize_callout_schema(connection)
            connection.commit()
        def persist_initial_state():
            existing_state = connection.execute(
                "SELECT 1 FROM automatic_callout_scan_state WHERE id=1"
            ).fetchone()
            if existing_state is None:
                latest_snapshot = connection.execute(
                    "SELECT COALESCE(MAX(id), 0) FROM snapshots"
                ).fetchone()[0]
                connection.execute(
                    """INSERT INTO automatic_callout_scan_state
                    (id, last_snapshot_id, updated_at) VALUES (1, ?, ?)""",
                    (latest_snapshot, _now()),
                )
            connection.execute(
                """UPDATE automatic_callouts
                SET delivery_status='delivery_uncertain',
                    last_error='process_interrupted_during_discord_delivery',
                    updated_at=?
                WHERE delivery_status='sending'""",
                (_now(),),
            )

        run_write_transaction(
            connection,
            "initialize_callout_state",
            persist_initial_state,
            component="callout_scan",
        )
    finally:
        connection.close()


def scan_new_snapshots(*, historical_snapshot_id=None):
    if historical_snapshot_id is not None and (
        isinstance(historical_snapshot_id, bool)
        or not isinstance(historical_snapshot_id, int)
        or historical_snapshot_id <= 0
    ):
        raise ValueError("historical_snapshot_id must be a positive integer.")
    connection = _open_database()
    try:
        state = connection.execute(
            "SELECT last_snapshot_id FROM automatic_callout_scan_state WHERE id=1"
        ).fetchone()
        if state is None:
            raise RuntimeError("Callout scanner has not been initialized.")
        security_columns = {
            row[1] for row in connection.execute(
                "PRAGMA table_info(security_observations)"
            )
        }
        snapshot_columns = {
            row[1] for row in connection.execute(
                "PRAGMA table_info(snapshots)"
            )
        }
        pairing_columns_sql = ", ".join(
            (
                f's."{field}"' if field in snapshot_columns
                else f'NULL AS "{field}"'
            )
            for field in (
                "target_token_mint", "base_token_mint", "base_token_symbol",
                "quote_token_mint", "quote_token_symbol", "quote_asset",
                "target_token_side", "pairing_status",
            )
        )
        market_source_ts_sql = (
            "s.market_source_ts"
            if "market_source_ts" in snapshot_columns
            else "NULL AS market_source_ts"
        )
        market_source_sql = (
            "s.market_source"
            if "market_source" in snapshot_columns
            else "NULL AS market_source"
        )
        market_data_status_sql = (
            "s.market_data_status"
            if "market_data_status" in snapshot_columns
            else "NULL AS market_data_status"
        )
        parse_status_sql = (
            "so.report_parse_status" if "report_parse_status" in security_columns
            else "NULL"
        )
        semantic_status_sql = (
            "so.report_semantic_status"
            if "report_semantic_status" in security_columns else "NULL"
        )
        freshness_status_sql = (
            "so.report_freshness_status"
            if "report_freshness_status" in security_columns else "NULL"
        )
        validation_status_sql = (
            "so.report_validation_json"
            if "report_validation_json" in security_columns else "NULL"
        )
        report_json_presence_sql = (
            "CASE WHEN so.report_json IS NOT NULL THEN 1 ELSE 0 END"
            if "report_json" in security_columns else "NULL"
        )
        rows = connection.execute(
            f"""SELECT s.id,s.mint,s.ts,s.found,s.dex_id,s.pair_address,
                      EXISTS (
                          SELECT 1 FROM callout_snapshot_rechecks r
                          WHERE r.snapshot_id=s.id
                            AND r.attempts<{CALLOUT_SNAPSHOT_RECHECK_MAX_ATTEMPTS}
                            AND (r.next_attempt_at IS NULL
                                 OR datetime(r.next_attempt_at)<=datetime(?))
                      ) AS is_due_recheck,
                      (SELECT r.created_at FROM callout_snapshot_rechecks r
                       WHERE r.snapshot_id=s.id) AS recheck_created_at,
                      (SELECT r.reason FROM callout_snapshot_rechecks r
                       WHERE r.snapshot_id=s.id) AS recheck_reason,
                      (SELECT r.attempts FROM callout_snapshot_rechecks r
                       WHERE r.snapshot_id=s.id) AS recheck_attempts,
                      {pairing_columns_sql},{market_source_ts_sql},
                      {market_source_sql},{market_data_status_sql},s.mcap,
                      s.market_cap_usd,s.fdv_usd,s.price_usd,s.liquidity_usd,
                      s.volume_h24_usd,s.price_change_m5_pct,
                      s.price_change_h1_pct,
                      s.buys_h24,s.sells_h24,s.txns_h24,
                      s.pair_created_at_ms,s.raw_json,
                      so.snapshot_id AS profile_security_snapshot_id,
                      so.http_status AS profile_http_status,
                      {parse_status_sql} AS profile_report_parse_status,
                      {semantic_status_sql} AS profile_report_semantic_status,
                      {freshness_status_sql} AS profile_report_freshness_status,
                      {validation_status_sql} AS profile_report_validation_json,
                      {report_json_presence_sql}
                          AS profile_report_json_present,
                      so.total_holders AS profile_total_holders,
                      so.launchpad AS profile_launchpad,
                      so.source_timestamp AS profile_source_timestamp,
                      so.observed_at AS profile_observed_at,
                      lo.launchpad AS lifecycle_launchpad,
                      lo.mint AS lifecycle_mint,
                      lo.status AS lifecycle_status,
                      lo.observed_at AS lifecycle_observed_at,
                      lo.source AS lifecycle_source,
                      lo.evidence_json AS lifecycle_evidence_json,
                      lo.migration_signature AS lifecycle_migration_signature,
                      lo.destination_pool AS lifecycle_destination_pool
            FROM snapshots s
            JOIN candidates c ON c.mint=s.mint
            LEFT JOIN security_observations so ON so.snapshot_id=s.id
            LEFT JOIN token_lifecycle_observations lo
              ON lo.snapshot_id=(
                  SELECT lifecycle.snapshot_id
                  FROM token_lifecycle_observations lifecycle
                  WHERE lifecycle.mint=s.mint
                    AND lifecycle.launchpad='pump.fun'
                    AND datetime(lifecycle.observed_at)<=datetime(s.ts)
                    AND lifecycle.source='pumpportal'
                    AND lifecycle.status='MIGRATED_CONFIRMED'
                    AND lifecycle.destination_pool IS NOT NULL
                    AND lifecycle.migration_signature IS NOT NULL
                  ORDER BY datetime(lifecycle.observed_at) DESC,
                           lifecycle.snapshot_id DESC
                  LIMIT 1
              )
            WHERE s.id > ? OR EXISTS (
                SELECT 1 FROM callout_snapshot_rechecks r
                WHERE r.snapshot_id=s.id
                  AND r.attempts<{CALLOUT_SNAPSHOT_RECHECK_MAX_ATTEMPTS}
                  AND (r.next_attempt_at IS NULL
                       OR datetime(r.next_attempt_at)<=datetime(?))
            ) OR s.id=?
            ORDER BY is_due_recheck DESC,s.id
            LIMIT ?""",
            (_now(), state[0], _now(), historical_snapshot_id or -1,
             SCAN_BATCH_SIZE),
        ).fetchall()
        if not rows:
            _process_ml_shadow_cycle(connection)
            return 0

        outcome_config = None
        inserted = 0
        freshness_cutoff = datetime.now(UTC) - timedelta(minutes=3)
        scan_now = _now()
        for row in rows:
            try:
                snapshot = dict(row)
                def clear_callout_recheck(snapshot_id):
                    return _delete_callout_snapshot_recheck(
                        connection,
                        snapshot_id,
                        expected_created_at=snapshot.get("recheck_created_at"),
                    )
                # A migration recheck can target a snapshot newer than the
                # main scan cursor. Treat it as a recheck for retry and cleanup
                # semantics regardless of its snapshot ID.
                is_recheck = bool(snapshot["is_due_recheck"])
                if (
                    is_recheck
                    and snapshot.get("recheck_reason")
                    == "final_rugcheck_liquidity_confirmation"
                ):
                    claim_result, _ = run_write_transaction(
                        connection,
                        "claim_final_rugcheck_confirmation",
                        lambda: connection.execute(
                            """UPDATE callout_snapshot_rechecks
                            SET attempts=1
                            WHERE snapshot_id=? AND created_at=?
                              AND reason='final_rugcheck_liquidity_confirmation'
                              AND attempts=0
                              AND (next_attempt_at IS NULL
                                   OR datetime(next_attempt_at)<=datetime(?))""",
                            (
                                snapshot["id"],
                                snapshot.get("recheck_created_at"),
                                scan_now,
                            ),
                        ).rowcount,
                        component="callout_scan",
                    )
                    if claim_result != 1:
                        continue
                if is_recheck:
                    # Recheck with current eligibility evidence while the
                    # underlying market snapshot remains within freshness.
                    snapshot["eligibility_as_of"] = scan_now
                try:
                    recheck_attempts = max(
                        0, int(snapshot.get("recheck_attempts") or 0)
                    )
                except (TypeError, ValueError, OverflowError):
                    recheck_attempts = 0
                if snapshot["found"] != 1:
                    if is_recheck:
                        clear_callout_recheck(snapshot["id"])
                    continue
                try:
                    snapshot_time = datetime.fromisoformat(
                        snapshot["ts"].replace("Z", "+00:00")
                    )
                    if snapshot_time.tzinfo is None:
                        snapshot_time = snapshot_time.replace(tzinfo=UTC)
                except (AttributeError, ValueError):
                    if snapshot["id"] <= state[0]:
                        clear_callout_recheck(row["id"])
                    continue
                historical_override = (
                    historical_snapshot_id == snapshot["id"]
                )
                if snapshot_time < freshness_cutoff and not historical_override:
                    if snapshot["id"] <= state[0]:
                        clear_callout_recheck(row["id"])
                    continue
                stage = _stage(snapshot)
                if snapshot.get("mint") is None:
                    if is_recheck:
                        clear_callout_recheck(snapshot["id"])
                    continue
                if stage != "post-migration":
                    if is_recheck:
                        clear_callout_recheck(snapshot["id"])
                    continue
                # Callouts must use exact-mint Solana Tracker market data.
                # Other market feeds remain available for tracking only.
                if snapshot.get("market_source") != "solana_tracker":
                    _queue_timing_recheck_for_same_pair_observation(
                        connection, snapshot, scan_now
                    )
                    if is_recheck:
                        clear_callout_recheck(snapshot["id"])
                    continue
                main_eligible = _filter_profile_allows_snapshot(
                    connection, row, snapshot, stage, metric_set="main"
                )
                test_only_eligible = _filter_profile_allows_snapshot(
                    connection, row, snapshot, stage,
                    metric_set="test_only",
                )
                if not main_eligible and not test_only_eligible:
                    kol_gate_pending = False
                    for metric_set in ("main", "test_only"):
                        decision_row = connection.execute(
                            f"SELECT decision_status,checks_json "
                            f"FROM {_eligibility_decision_table(metric_set)} "
                            "WHERE snapshot_id=?",
                            (snapshot["id"],),
                        ).fetchone()
                        if (
                            decision_row is None
                            or decision_row["decision_status"] != "PENDING"
                        ):
                            continue
                        decision_checks = _decoded_json(
                            decision_row["checks_json"]
                        )
                        kol_check = (
                            decision_checks.get("kol_wallet_holder_gate", {})
                            if isinstance(decision_checks, dict) else {}
                        )
                        if (
                            isinstance(kol_check, dict)
                            and kol_check.get("status") == "DEFER"
                        ):
                            kol_gate_pending = True
                            break
                    if kol_gate_pending:
                        next_attempt_at = (
                            datetime.now(UTC)
                            + timedelta(seconds=FINAL_RUGCHECK_RETRY_DELAY_SECONDS)
                        ).isoformat()
                        scan_time = _profile_time(scan_now) or datetime.now(UTC)
                        def schedule_kol_holder_recheck():
                            _queue_kol_holder_scan(
                                connection, snapshot["mint"], scan_time
                            )
                            _schedule_callout_snapshot_recheck(
                                connection,
                                snapshot["id"],
                                snapshot["mint"],
                                next_attempt_at,
                                reason="kol_wallet_holder_threshold",
                            )

                        run_write_transaction(
                            connection,
                            "schedule_kol_wallet_holder_recheck",
                            schedule_kol_holder_recheck,
                            component="callout_scan",
                        )
                    elif is_recheck:
                        clear_callout_recheck(snapshot["id"])
                    continue
                main_saved_checks = _read_eligibility_checks(
                    connection, snapshot["id"], "main"
                )
                test_saved_checks = _read_eligibility_checks(
                    connection, snapshot["id"], "test_only"
                )
                instant_callout = (
                    main_eligible
                    and main_saved_checks.get(
                        "instant_volume_call_gate", {}
                    ).get("status") == "PASS"
                ) or (
                    test_only_eligible
                    and test_saved_checks.get(
                        "instant_volume_call_gate", {}
                    ).get("status") == "PASS"
                )
                # Callout timing normally checks market-data freshness and
                # pool age. The explicit instant path dispatches immediately.
                timing_config = _load_callout_timing_config()
                timing = (
                    {
                        "status": "pass",
                        "reason": "instant_volume_liquidity_rule",
                    }
                    if instant_callout else
                    _pre_dispatch_timing_assessment(
                        snapshot,
                        {},
                        config=timing_config,
                    )
                )
                held_row = connection.execute(
                    "SELECT first_deferred_at FROM callout_timing_holds WHERE mint=?",
                    (snapshot["mint"],),
                ).fetchone()
                if held_row is not None and timing["status"] == "defer":
                    held_since = _profile_time(held_row["first_deferred_at"])
                    max_hold = _number(
                        timing_config.get("timing_hold_max_minutes", 30)
                    )
                    if (
                        held_since is not None and max_hold is not None
                        and (datetime.now(UTC) - held_since).total_seconds()
                        >= max_hold * 60
                        and timing.get("reason") != "pool_age_confirmation_pending"
                    ):
                        timing = {
                            "status": "unknown",
                            "reason": "timing_hold_expired",
                        }
                if timing["status"] == "defer":
                    now_dt = datetime.now(UTC)
                    interval = max(
                        1,
                        int(timing_config.get(
                            "timing_hold_observation_interval_seconds", 60
                        )),
                    )
                    latest_observation = connection.execute(
                        """SELECT ts FROM snapshots WHERE mint=? AND found=1
                        ORDER BY ts DESC,id DESC LIMIT 1""",
                        (snapshot["mint"],),
                    ).fetchone()
                    observed_at = (
                        _profile_time(latest_observation["ts"])
                        if latest_observation is not None else None
                    )
                    hold_base_time = max(observed_at or now_dt, now_dt)
                    def persist_timing_defer():
                        if main_eligible:
                            _persist_callout_dispatch_outcome(
                                connection,
                                snapshot["id"],
                                "deterministic_eligibility_passed",
                                "all_main_deterministic_gates_passed",
                            )
                        next_at = _persist_callout_timing_hold(
                            connection,
                            snapshot["mint"],
                            hold_base_time,
                            now_dt,
                            interval,
                            timing["reason"],
                        )
                        _schedule_callout_snapshot_recheck(
                            connection,
                            snapshot["id"],
                            snapshot["mint"],
                            next_at,
                            reason=timing["reason"],
                        )
                        if main_eligible:
                            _persist_callout_dispatch_outcome(
                                connection,
                                snapshot["id"],
                                "deferred",
                                timing["reason"],
                                details={"next_observation_at": next_at},
                            )
                        return next_at

                    run_write_transaction(
                        connection,
                        "persist_callout_timing_defer",
                        persist_timing_defer,
                        component="callout_scan",
                    )
                    _capture_ml_shadow_decision(connection, snapshot["id"])
                    LOGGER.info(
                        "Callout deferred snapshot_id=%s mint=%s reason=%s.",
                        snapshot["id"],
                        snapshot["mint"],
                        timing["reason"],
                    )
                    continue
                def persist_timing_pass():
                    connection.execute(
                        "DELETE FROM callout_timing_holds WHERE mint=?",
                        (snapshot["mint"],),
                    )
                    if main_eligible:
                        _persist_callout_dispatch_outcome(
                            connection,
                            snapshot["id"],
                            "deterministic_eligibility_passed",
                            "all_main_deterministic_gates_passed",
                        )

                run_write_transaction(
                    connection,
                    "persist_callout_eligibility_for_final_gates",
                    persist_timing_pass,
                    component="callout_scan",
                )
                # The instant-volume path skips only RugCheck liquidity
                # confirmation; its saved RugCheck risk gate must still pass.
                if not main_eligible:
                    test_checks = _read_eligibility_checks(
                        connection, snapshot["id"], "test_only"
                    )
                    previous_test_final = test_checks.get(
                        "final_rugcheck_liquidity"
                    )
                    test_retry_attempt = bool(
                        is_recheck
                        and row["recheck_reason"]
                        == "final_rugcheck_liquidity_confirmation"
                        and isinstance(previous_test_final, dict)
                        and previous_test_final.get("status") == "RETRY"
                    )
                    test_instant_callout = (
                        test_checks.get("instant_volume_call_gate", {}).get(
                            "status"
                        ) == "PASS"
                    )
                    test_final_check = (
                        {
                            "status": "PASS",
                            "action": "allow",
                            "reason": "instant_volume_liquidity_rule",
                        }
                        if test_instant_callout else
                        _final_rugcheck_liquidity_check(
                            snapshot["mint"],
                            retry_attempt=test_retry_attempt,
                            metric_set="test_only",
                        )
                    )
                    test_checks, test_decision_status = (
                        _record_final_rugcheck_decision(
                            connection,
                            snapshot,
                            stage,
                            "test_only",
                            test_final_check,
                            retry_attempt=test_retry_attempt,
                        )
                    )
                    if test_final_check.get("status") == "RETRY":
                        next_attempt_at = (
                            datetime.now(UTC)
                            + timedelta(
                                seconds=FINAL_RUGCHECK_RETRY_DELAY_SECONDS
                            )
                        ).isoformat()

                        def schedule_test_only_rugcheck_confirmation():
                            _schedule_callout_snapshot_recheck(
                                connection,
                                snapshot["id"],
                                snapshot["mint"],
                                next_attempt_at,
                                reason="final_rugcheck_liquidity_confirmation",
                            )

                        run_write_transaction(
                            connection,
                            "schedule_test_only_rugcheck_confirmation",
                            schedule_test_only_rugcheck_confirmation,
                            component="callout_scan",
                        )
                        LOGGER.info(
                            "TEST ONLY RugCheck follow-up scheduled "
                            "mint=%s snapshot_id=%s reason=%s liquidity_usd=%s",
                            snapshot["mint"], snapshot["id"],
                            test_final_check.get("reason"),
                            test_final_check.get("observed_value_usd"),
                        )
                        continue
                    if test_decision_status == "ELIGIBLE":
                        inserted += _create_test_only_callout(
                            connection,
                            row,
                            snapshot,
                            stage,
                            timing,
                            test_checks,
                        )
                    elif is_recheck:
                        clear_callout_recheck(snapshot["id"])
                    continue
                main_checks_before_final = _read_eligibility_checks(
                    connection, snapshot["id"], "main"
                )
                previous_main_final = main_checks_before_final.get(
                    "final_rugcheck_liquidity"
                )
                main_retry_attempt = bool(
                    is_recheck
                    and row["recheck_reason"]
                    == "final_rugcheck_liquidity_confirmation"
                    and isinstance(previous_main_final, dict)
                    and previous_main_final.get("status") == "RETRY"
                )
                main_instant_callout = (
                    main_saved_checks.get("instant_volume_call_gate", {}).get(
                        "status"
                    ) == "PASS"
                )
                final_rugcheck_check = (
                    {
                        "status": "PASS",
                        "action": "allow",
                        "reason": "instant_volume_liquidity_rule",
                    }
                    if main_instant_callout else
                    _final_rugcheck_liquidity_check(
                        snapshot["mint"],
                        retry_attempt=main_retry_attempt,
                    )
                )
                test_checks_before_final = _read_eligibility_checks(
                    connection, snapshot["id"], "test_only"
                )
                previous_test_final = test_checks_before_final.get(
                    "final_rugcheck_liquidity"
                )
                test_retry_attempt = bool(
                    test_only_eligible
                    and is_recheck
                    and row["recheck_reason"]
                    == "final_rugcheck_liquidity_confirmation"
                    and isinstance(previous_test_final, dict)
                    and previous_test_final.get("status") == "RETRY"
                )
                test_final_rugcheck_check = (
                    _reclassify_final_rugcheck_liquidity_check(
                        final_rugcheck_check,
                        retry_attempt=test_retry_attempt,
                        metric_set="test_only",
                    )
                    if test_only_eligible else None
                )
                test_checks = None
                test_decision_status = None
                if (
                    final_rugcheck_check.get("status") == "RETRY"
                    or (
                        isinstance(test_final_rugcheck_check, dict)
                        and test_final_rugcheck_check.get("status") == "RETRY"
                    )
                ):
                    next_attempt_at = (
                        datetime.now(UTC)
                        + timedelta(seconds=FINAL_RUGCHECK_RETRY_DELAY_SECONDS)
                    ).isoformat()

                    def schedule_final_rugcheck_confirmation():
                        _schedule_callout_snapshot_recheck(
                            connection,
                            snapshot["id"],
                            snapshot["mint"],
                            next_attempt_at,
                            reason="final_rugcheck_liquidity_confirmation",
                        )

                    run_write_transaction(
                        connection,
                        "schedule_final_rugcheck_confirmation",
                        schedule_final_rugcheck_confirmation,
                        component="callout_scan",
                    )
                    main_checks, main_decision_status = (
                        _record_final_rugcheck_decision(
                            connection,
                            snapshot,
                            stage,
                            "main",
                            final_rugcheck_check,
                            retry_attempt=main_retry_attempt,
                        )
                    )
                    if isinstance(test_final_rugcheck_check, dict):
                        test_checks, test_decision_status = (
                            _record_final_rugcheck_decision(
                                connection,
                                snapshot,
                                stage,
                                "test_only",
                                test_final_rugcheck_check,
                                retry_attempt=test_retry_attempt,
                            )
                        )
                    if main_decision_status == "PENDING":
                        _persist_callout_dispatch_outcome(
                            connection,
                            snapshot["id"],
                            "deferred",
                            "final_rugcheck_confirmation_scheduled",
                            details={"next_attempt_at": next_attempt_at},
                        )
                    elif main_eligible:
                        _persist_callout_dispatch_outcome(
                            connection,
                            snapshot["id"],
                            "ineligible",
                            final_rugcheck_check.get("reason")
                            or "final_rugcheck_liquidity_not_confirmed",
                            details=final_rugcheck_check,
                        )
                    LOGGER.info(
                        "RugCheck follow-up scheduled mint=%s "
                        "snapshot_id=%s main_reason=%s test_only_reason=%s "
                        "main_liquidity=%s test_only_liquidity=%s",
                        snapshot["mint"], snapshot["id"],
                        final_rugcheck_check.get("reason"),
                        (
                            test_final_rugcheck_check.get("reason")
                            if isinstance(test_final_rugcheck_check, dict)
                            else "not_eligible"
                        ),
                        final_rugcheck_check.get("observed_value_usd"),
                        (
                            test_final_rugcheck_check.get("observed_value_usd")
                            if isinstance(test_final_rugcheck_check, dict)
                            else None
                        ),
                    )
                    continue
                main_checks, main_decision_status = (
                    _record_final_rugcheck_decision(
                        connection,
                        snapshot,
                        stage,
                        "main",
                        final_rugcheck_check,
                        retry_attempt=main_retry_attempt,
                    )
                )
                if isinstance(test_final_rugcheck_check, dict):
                    test_checks, test_decision_status = (
                        _record_final_rugcheck_decision(
                            connection,
                            snapshot,
                            stage,
                            "test_only",
                            test_final_rugcheck_check,
                            retry_attempt=test_retry_attempt,
                        )
                    )
                eligibility_checks = main_checks
                final_check_failed = main_decision_status != "ELIGIBLE"
                if final_check_failed:
                    LOGGER.warning(
                        "MAIN RugCheck liquidity check blocked callout "
                        "mint=%s snapshot_id=%s liquidity_usd=%s required=%s",
                        snapshot["mint"],
                        snapshot["id"],
                        final_rugcheck_check.get("observed_value_usd"),
                        final_rugcheck_check.get("required"),
                    )
                    if main_eligible:
                        _persist_callout_dispatch_outcome(
                            connection,
                            snapshot["id"],
                            "ineligible",
                            final_rugcheck_check.get("reason") or
                            "final_rugcheck_liquidity_not_confirmed",
                            details=final_rugcheck_check,
                        )
                    if test_decision_status == "ELIGIBLE":
                        inserted += _create_test_only_callout(
                            connection,
                            row,
                            snapshot,
                            stage,
                            timing,
                            test_checks,
                        )
                    if is_recheck:
                        clear_callout_recheck(snapshot["id"])
                    continue
                if main_instant_callout:
                    instant_gate = main_saved_checks.get(
                        "instant_volume_call_gate", {}
                    )
                    LOGGER.info(
                        "Instant volume callout thresholds passed "
                        "mint=%s snapshot_id=%s volume_to_market_cap=%s "
                        "solana_tracker_liquidity_usd=%s",
                        snapshot["mint"],
                        snapshot["id"],
                        instant_gate.get("observed_volume_to_market_cap"),
                        instant_gate.get(
                            "observed_solana_tracker_liquidity_usd"
                        ),
                    )
                else:
                    LOGGER.info(
                        "Final RugCheck liquidity check passed "
                        "mint=%s snapshot_id=%s liquidity_usd=%.2f "
                        "required=%s source=%s",
                        snapshot["mint"],
                        snapshot["id"],
                        final_rugcheck_check["observed_value_usd"],
                        final_rugcheck_check.get("required"),
                        final_rugcheck_check.get("source"),
                    )
                # Alert dispatch depends only on deterministic eligibility.
                # Social discovery and Groq thesis work run after Discord delivery.
                features, assessment = _snapshot_features(connection, row)
                eligibility_row = connection.execute(
                    "SELECT checks_json FROM callout_eligibility_decisions "
                    "WHERE snapshot_id=?",
                    (snapshot["id"],),
                ).fetchone()
                eligibility_checks = (
                    _decoded_json(eligibility_row["checks_json"])
                    if eligibility_row is not None else {}
                )
                attention_check = (
                    eligibility_checks.get("x_account_attention_gate", {})
                    if isinstance(eligibility_checks, dict) else {}
                )
                social_evidence = (
                    attention_check.get("social_evidence")
                    if isinstance(attention_check, dict) else None
                )
                if (
                    isinstance(social_evidence, dict)
                    and social_evidence.get("status") == "available"
                ):
                    assessment["x_social_evidence"] = social_evidence
                assessment["pre_dispatch_timing"] = timing
                if historical_override:
                    assessment["historical_callout_override"] = {
                        "basis": "user_requested_callout_at_observed_market_cap",
                        "market_data_observed_at": snapshot.get(
                            "market_source_ts"
                        ),
                        "callout_market_cap_usd": snapshot.get(
                            "market_cap_usd"
                        ),
                    }
                assessment["social_analysis"] = {
                    "role": "advisory_post_callout",
                    "eligibility_effect": "none",
                    "status": "deferred_until_after_delivery",
                }
                assessment["metric_set"] = "MAIN"
                assessment["stage_timings_ms"] = {}
                migration_evidence_at = _profile_time(
                    snapshot.get("lifecycle_observed_at")
                )
                eligibility_completed_at = datetime.now(UTC)
                if migration_evidence_at is not None:
                    LOGGER.info(
                        "Migration eligibility completed mint=%s snapshot_id=%s "
                        "market_source=%s decision=eligible "
                        "migration_to_eligibility_ms=%.1f",
                        snapshot["mint"], snapshot["id"],
                        snapshot.get("market_source"),
                        max(
                            0.0,
                            (eligibility_completed_at - migration_evidence_at)
                            .total_seconds() * 1000,
                        ),
                    )
                _capture_ml_shadow_decision(connection, snapshot["id"])
                if outcome_config is None:
                    outcome_config = _load_callout_outcome_config()
                timestamp = snapshot["ts"]
                now = _now()
                late_price_change = connection.execute(
                    """SELECT m5_pct,h1_pct,observed_at
                    FROM callout_price_change_jobs
                    WHERE snapshot_id=? AND status='complete'
                      AND (m5_pct IS NOT NULL OR h1_pct IS NOT NULL)""",
                    (snapshot["id"],),
                ).fetchone()
                if late_price_change is not None:
                    metrics = features.get("metrics")
                    metrics = metrics if isinstance(metrics, dict) else {}
                    for window in ("m5", "h1"):
                        value = late_price_change[f"{window}_pct"]
                        if value is not None:
                            metrics[f"price_change_{window}_pct"] = value
                    features["metrics"] = metrics
                    features["late_price_change_observation"] = {
                        "source": "DexScreener exact pool",
                        "observed_at": late_price_change["observed_at"],
                    }
                def persist_callout():
                    if not _callout_has_confirmed_rugcheck_liquidity(
                        connection,
                        {
                            "mint": snapshot["mint"],
                            "snapshot_id": snapshot["id"],
                            "stage": stage,
                        },
                    ):
                        _persist_callout_dispatch_outcome(
                            connection,
                            snapshot["id"],
                            "not_created",
                            "rugcheck_liquidity_confirmation_not_persisted",
                            details={"mint": snapshot["mint"]},
                        )
                        return 0
                    cursor = connection.execute(
                        """INSERT OR IGNORE INTO automatic_callouts
                        (mint,stage,snapshot_id,callout_ts,entry_mcap,entry_price,
                         entry_liquidity_usd,pair_address,dex_id,
                         decision_features_json,assessment_json,narrative_status,
                         delivery_status,performance_cursor_snapshot_id,
                         peak_mcap,peak_mcap_ts,peak_price,peak_price_ts,
                         outcome_config_json,outcome_status,
                         access_mention_status,created_at,updated_at)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?, 'queued',?,?,?,?,?, ?,
                         'not_tracked','pending',?,?)""",
                        (
                            snapshot["mint"], stage, snapshot["id"], timestamp,
                            snapshot["market_cap_usd"], snapshot["price_usd"],
                            snapshot["liquidity_usd"], snapshot["pair_address"],
                            snapshot["dex_id"], _json(features), _json(assessment),
                            "pending", snapshot["id"], None, None, None, None,
                            _json(outcome_config), now, now,
                        ),
                    )
                    if cursor.rowcount:
                        connection.execute(
                            "DELETE FROM callout_timing_holds WHERE mint=?",
                            (snapshot["mint"],),
                        )
                        _persist_callout_dispatch_outcome(
                            connection, snapshot["id"], "queued", "callout_created",
                            details={
                                "mint": snapshot["mint"],
                                "stage": stage,
                                "eligibility_basis": "deterministic_gates",
                            },
                        )
                    else:
                        existing = connection.execute(
                            """SELECT id,snapshot_id FROM automatic_callouts
                            WHERE snapshot_id=? OR (mint=? AND stage=?)
                            ORDER BY id LIMIT 1""",
                            (snapshot["id"], snapshot["mint"], stage),
                        ).fetchone()
                        _persist_callout_dispatch_outcome(
                            connection, snapshot["id"], "not_created",
                            "callout_already_exists_for_snapshot_or_stage",
                            details={
                                "existing_callout_id": existing["id"] if existing else None,
                                "existing_snapshot_id": existing["snapshot_id"] if existing else None,
                            },
                        )
                    return cursor.rowcount

                callout_inserted, _ = run_write_transaction(
                    connection, "persist_automatic_callout", persist_callout,
                    component="callout_scan",
                )
                inserted += callout_inserted
                if (
                    test_only_eligible
                    and test_decision_status == "ELIGIBLE"
                    and test_checks is not None
                ):
                    inserted += _create_test_only_callout(
                        connection,
                        row,
                        snapshot,
                        stage,
                        timing,
                        test_checks,
                    )
                if callout_inserted:
                    migration_evidence_at = _profile_time(
                        snapshot.get("lifecycle_observed_at")
                    )
                    callout_created_at = _profile_time(now)
                    if (
                        migration_evidence_at is not None
                        and callout_created_at is not None
                    ):
                        LOGGER.info(
                            "Eligible callout queued mint=%s snapshot_id=%s "
                            "migration_evidence_to_callout_ms=%.1f",
                            snapshot["mint"],
                            snapshot["id"],
                            max(
                                0.0,
                                (callout_created_at - migration_evidence_at)
                                .total_seconds() * 1000,
                            ),
                        )
            except Exception as error:
                LOGGER.exception(
                    "Callout scan failed snapshot_id=%s mint=%s.",
                    row["id"],
                    row["mint"],
                )
                try:
                    connection.rollback()
                    _persist_callout_dispatch_outcome(
                        connection,
                        row["id"],
                        "error",
                        type(error).__name__,
                        details={"message": _safe_groq_text(error, 500)},
                    )
                except sqlite3.Error:
                    connection.rollback()
                    LOGGER.exception(
                        "Could not persist callout scan failure "
                        "snapshot_id=%s.",
                        row["id"],
                    )
                is_recheck = bool(row["is_due_recheck"])
                if is_recheck:
                    run_write_transaction(
                        connection,
                        "record_callout_recheck_failure",
                        lambda: connection.execute(
                            """UPDATE callout_snapshot_rechecks
                            SET attempts=attempts+1,last_error=?,
                                next_attempt_at=datetime('now','+1 minute')
                            WHERE snapshot_id=?""",
                            (str(error)[:500], row["id"]),
                        ),
                        component="callout_scan",
                    )
                    LOGGER.exception(
                        "Callout snapshot recheck failed snapshot_id=%s mint=%s",
                        row["id"], row["mint"],
                    )
                    continue
                raise
            else:
                if bool(row["is_due_recheck"]):
                    clear_callout_recheck(row["id"])
        _advance_callout_scan_state(
            connection, max(row["id"] for row in rows if row["id"] > state[0])
            if any(row["id"] > state[0] for row in rows)
            else state[0]
        )
        _update_callout_outcomes(connection)
        _process_ml_shadow_cycle(connection)
        return inserted
    finally:
        connection.close()


def _process_ml_shadow_cycle(connection):
    try:
        process_ml_pipeline(connection)
    except Exception:
        LOGGER.exception(
            "Shadow ML maintenance failed; existing callout behavior "
            "will continue."
        )


def _capture_ml_shadow_decision(connection, snapshot_id):
    try:
        run_write_transaction(
            connection,
            "capture_ml_shadow_decision",
            lambda: capture_eligible_decision(connection, snapshot_id),
            component="ml_pipeline",
        )
    except Exception:
        LOGGER.exception(
            "Shadow ML capture failed for snapshot_id=%s; existing "
            "callout behavior will continue.",
            snapshot_id,
        )


def _advance_callout_scan_state(connection, last_snapshot_id):
    # End the read snapshot before requesting a write lock. The scanner must
    # observe commits that landed while it was evaluating the batch.
    connection.commit()
    return run_write_transaction(
        connection,
        "advance_callout_scan_state",
        lambda: connection.execute(
            """UPDATE automatic_callout_scan_state
            SET last_snapshot_id=MAX(last_snapshot_id,?),updated_at=? WHERE id=1""",
            (last_snapshot_id, _now()),
        ),
        component="callout_scan",
    )


def _update_callout_outcomes(connection, now=None):
    updates = _callout_outcome_updates(connection, now or datetime.now(UTC))
    if not updates:
        return

    return run_write_transaction(
        connection,
        "persist_callout_outcomes",
        lambda: connection.executemany(
            """UPDATE automatic_callouts
            SET outcome_status=?,outcome_return_pct=?,outcome_resolved_ts=?,
                updated_at=?
            WHERE id=? AND outcome_status='pending'""",
            updates,
        ),
        component="callout_outcomes",
    )


def _callout_outcome_updates(connection, now):
    pending = connection.execute(
        """SELECT id,mint,snapshot_id,callout_ts,entry_mcap,entry_price,pair_address,
                  outcome_config_json
        FROM automatic_callouts
        WHERE outcome_status='pending'
          AND CASE WHEN json_valid(outcome_config_json)=1
                   THEN json_extract(outcome_config_json,'$.rule_id')
              END IN (?,?,?)""",
        (
            CALLOUT_OUTCOME_RULE_ID,
            RETIRED_CALLOUT_OUTCOME_RULE_ID,
            LEGACY_CALLOUT_OUTCOME_RULE_ID,
        ),
    ).fetchall()
    updates = []
    updated_at = _now()
    for callout in pending:
        observations = connection.execute(
            """SELECT id,ts,found,pair_address,price_usd,market_cap_usd
            FROM snapshots
            WHERE mint=? AND id>?
            ORDER BY id""",
            (callout["mint"], callout["snapshot_id"]),
        ).fetchall()
        outcome, outcome_return_pct, resolved_ts = _resolve_callout_outcome(
            callout, observations, now
        )
        if outcome == "pending":
            continue
        updates.append((outcome, outcome_return_pct, resolved_ts, updated_at, callout["id"]))
    return updates


def _callout_has_confirmed_rugcheck_liquidity(
    connection, callout, *, metric_set="main"
):
    decision_table = _eligibility_decision_table(metric_set)
    if metric_set == "main":
        initial_minimum = FINAL_RUGCHECK_RETRY_FLOOR_USD
        confirmation_minimum = FINAL_RUGCHECK_RETRY_PASS_USD
    else:
        initial_minimum = TEST_ONLY_FINAL_RUGCHECK_RETRY_FLOOR_USD
        confirmation_minimum = TEST_ONLY_FINAL_RUGCHECK_RETRY_PASS_USD
    decision = connection.execute(
        f"""SELECT decision_status,checks_json
        FROM {decision_table}
        WHERE snapshot_id=? AND mint=? AND stage='post-migration'""",
        (callout["snapshot_id"], callout["mint"]),
    ).fetchone()
    if decision is None or decision["decision_status"] != "ELIGIBLE":
        return False
    checks = _decoded_json(decision["checks_json"])
    if not isinstance(checks, dict):
        return False
    instant_gate = checks.get("instant_volume_call_gate")
    if (
        isinstance(instant_gate, dict)
        and instant_gate.get("status") == "PASS"
    ):
        confirmation = checks.get("final_rugcheck_liquidity")
        return (
            isinstance(confirmation, dict)
            and confirmation.get("status") == "PASS"
            and confirmation.get("reason") == "instant_volume_liquidity_rule"
        )
    initial = checks.get("final_rugcheck_liquidity_initial")
    confirmation = checks.get("final_rugcheck_liquidity")
    initial_liquidity = (
        _number(initial.get("observed_value_usd"))
        if isinstance(initial, dict) else None
    )
    confirmed_liquidity = (
        _number(confirmation.get("observed_value_usd"))
        if isinstance(confirmation, dict) else None
    )
    return bool(
        isinstance(initial, dict)
        and initial.get("status") == "PASS"
        and initial_liquidity is not None
        and initial_liquidity >= initial_minimum
        and isinstance(confirmation, dict)
        and confirmation.get("status") == "PASS"
        and confirmed_liquidity is not None
        and confirmed_liquidity >= confirmation_minimum
    )


def get_queued_callouts(limit=25):
    connection = _open_database()
    try:
        _update_callout_outcomes(connection)
        now = _now()
        queued = connection.execute(
            """SELECT * FROM automatic_callouts
            WHERE delivery_status='queued'
              AND stage='post-migration'
            ORDER BY id"""
        ).fetchall()
        eligible = []
        for row in queued:
            if not _callout_has_confirmed_rugcheck_liquidity(connection, row):
                continue
            if (
                row["next_attempt_at"] is None
                or row["next_attempt_at"] <= now
            ) and len(eligible) < max(1, limit):
                eligible.append(dict(row))
        return eligible
    finally:
        connection.close()


def get_queued_test_only_callouts(limit=25):
    connection = _open_database()
    try:
        now = _now()
        queued = connection.execute(
            """SELECT * FROM test_only_callouts
            WHERE delivery_status='queued'
            ORDER BY id"""
        ).fetchall()
        eligible = []
        for row in queued:
            if not _callout_has_confirmed_rugcheck_liquidity(
                connection, row, metric_set="test_only"
            ):
                continue
            if (
                row["next_attempt_at"] is None
                or row["next_attempt_at"] <= now
            ) and len(eligible) < max(1, limit):
                eligible.append(dict(row))
        return eligible
    finally:
        connection.close()


def mark_test_only_callout_sending(callout_id, channel_id):
    connection = _open_database()
    try:
        now = _now()

        def persist_sending():
            row = connection.execute(
                """SELECT mint,snapshot_id FROM test_only_callouts
                WHERE id=? AND delivery_status='queued'""",
                (callout_id,),
            ).fetchone()
            if row is None:
                return False
            if not _callout_has_confirmed_rugcheck_liquidity(
                connection, row, metric_set="test_only"
            ):
                connection.execute(
                    """UPDATE test_only_callouts
                    SET delivery_status='failed',
                        last_error='test_only_rugcheck_confirmation_not_passed',
                        updated_at=?
                    WHERE id=? AND delivery_status='queued'""",
                    (now, callout_id),
                )
                return False
            cursor = connection.execute(
                """UPDATE test_only_callouts
                SET delivery_status='sending',delivery_attempts=delivery_attempts+1,
                    discord_channel_id=?,next_attempt_at=NULL,last_error=NULL,
                    updated_at=?
                WHERE id=? AND delivery_status='queued'""",
                (str(channel_id), now, callout_id),
            )
            return cursor.rowcount == 1

        sent, _ = run_write_transaction(
            connection,
            "mark_test_only_callout_sending",
            persist_sending,
            component="callout_delivery",
        )
        return bool(sent)
    finally:
        connection.close()


def mark_test_only_callout_sent(callout_id, message_id):
    connection = _open_database()
    try:
        now = _now()
        def persist_sent():
            cursor = connection.execute(
                """UPDATE test_only_callouts
                SET delivery_status='sent',discord_message_id=?,
                    discord_sent_at=?,last_error=NULL,updated_at=?
                WHERE id=? AND delivery_status='sending'""",
                (str(message_id), now, now, callout_id),
            )
            if cursor.rowcount:
                _enqueue_test_only_callout_thesis(connection, callout_id)
            return cursor

        cursor, _ = run_write_transaction(
            connection,
            "mark_test_only_callout_sent",
            persist_sent,
            component="callout_delivery",
        )
        return cursor.rowcount == 1
    finally:
        connection.close()


def mark_test_only_callout_render_failed(callout_id):
    connection = _open_database()
    try:
        run_write_transaction(
            connection,
            "mark_test_only_callout_render_failed",
            lambda: connection.execute(
                """UPDATE test_only_callouts
                SET delivery_status='failed',
                    last_error='test_only_embed_render_failed',updated_at=?
                WHERE id=? AND delivery_status='queued'""",
                (_now(), callout_id),
            ),
            component="callout_delivery",
        )
    finally:
        connection.close()


def mark_test_only_callout_delivery_error(
    callout_id, error, retryable=False
):
    connection = _open_database()
    try:
        now = datetime.now(UTC)
        next_attempt_at = (
            (now + timedelta(seconds=DELIVERY_RETRY_SECONDS)).isoformat()
            if retryable else None
        )
        status = "queued" if retryable else "delivery_uncertain"
        run_write_transaction(
            connection,
            "mark_test_only_callout_delivery_error",
            lambda: connection.execute(
                """UPDATE test_only_callouts
                SET delivery_status=?,next_attempt_at=?,last_error=?,
                    updated_at=?
                WHERE id=? AND delivery_status='sending'""",
                (status, next_attempt_at, str(error)[:1000], _now(), callout_id),
            ),
            component="callout_delivery",
        )
    finally:
        connection.close()


def mark_callout_sending(callout_id, channel_id):
    connection = _open_database()
    try:
        now = _now()

        def persist_sending():
            row = connection.execute(
                """SELECT mint,snapshot_id FROM automatic_callouts
                WHERE id=? AND delivery_status='queued'
                  AND stage='post-migration'""",
                (callout_id,),
            ).fetchone()
            if row is None:
                return False
            if not _callout_has_confirmed_rugcheck_liquidity(
                connection, row
            ):
                connection.execute(
                    """UPDATE automatic_callouts
                    SET delivery_status='failed',
                        last_error='rugcheck_liquidity_confirmation_not_passed',
                        updated_at=?
                    WHERE id=? AND delivery_status='queued'""",
                    (now, callout_id),
                )
                return False
            cursor = connection.execute(
                """UPDATE automatic_callouts
                SET delivery_status='sending',delivery_attempts=delivery_attempts+1,
                    discord_channel_id=?,next_attempt_at=NULL,last_error=NULL,
                    updated_at=?
                WHERE id=? AND delivery_status='queued'
                  AND stage='post-migration'""",
                (str(channel_id), now, callout_id),
            )
            return cursor.rowcount == 1

        sent, _ = run_write_transaction(
            connection,
            "mark_callout_sending",
            persist_sending,
            component="callout_delivery",
        )
        return bool(sent)
    finally:
        connection.close()


def mark_callout_render_failed(callout_id):
    connection = _open_database()
    try:
        run_write_transaction(connection, "mark_callout_render_failed", lambda: connection.execute(
            """UPDATE automatic_callouts
            SET delivery_status='failed',
                last_error='automatic_callout_embed_render_failed',
                updated_at=?
            WHERE id=? AND delivery_status='queued'""",
            (_now(), callout_id),
        ), component="callout_delivery")
    finally:
        connection.close()


def mark_callout_sent(callout_id, message_id):
    connection = _open_database()
    try:
        def persist_sent():
            delivered_at = _now()
            cursor = connection.execute(
            """UPDATE automatic_callouts
            SET delivery_status='sent',discord_message_id=?,discord_sent_at=?,
                last_error=NULL,
                updated_at=? WHERE id=? AND delivery_status='sending'
                  AND stage='post-migration'""",
            (str(message_id), delivered_at, delivered_at, callout_id),
            )
            if cursor.rowcount:
                _enqueue_callout_thesis(connection, callout_id)
                callout = connection.execute(
                    """SELECT c.mint,c.stage,l.migration_signature,
                              l.evidence_json
                    FROM automatic_callouts c
                    LEFT JOIN token_lifecycle_observations l
                      ON l.snapshot_id=c.snapshot_id
                    WHERE c.id=?""",
                    (callout_id,),
                ).fetchone()
                if callout is not None:
                    event_id = callout["migration_signature"]
                    if isinstance(event_id, str) and event_id:
                        connection.execute(
                            """UPDATE migration_enrichment_jobs
                            SET callout_delivered_at=?,updated_at=?
                            WHERE event_id=? AND mint=?""",
                            (
                                delivered_at, delivered_at, event_id,
                                callout["mint"],
                            ),
                        )
            return cursor
        cursor, _ = run_write_transaction(
            connection, "mark_callout_sent", persist_sent,
            component="callout_delivery",
        )
        return cursor.rowcount == 1
    finally:
        connection.close()


def get_pending_callout_access_mentions(limit=25):
    """Return durable role-mention work for callouts already delivered."""
    connection = _open_database()
    try:
        return [dict(row) for row in connection.execute(
            """SELECT id,mint,discord_channel_id,discord_message_id
            FROM automatic_callouts
            WHERE delivery_status='sent' AND access_mention_status='pending'
            ORDER BY id LIMIT ?""",
            (max(1, int(limit)),),
        )]
    finally:
        connection.close()


def mark_callout_access_mention_sending(callout_id):
    connection = _open_database()
    try:
        changed, _ = run_write_transaction(
            connection, "mark_callout_access_mention_sending",
            lambda: connection.execute(
                """UPDATE automatic_callouts
                SET access_mention_status='sending',access_mention_error=NULL,
                    updated_at=?
                WHERE id=? AND delivery_status='sent'
                  AND access_mention_status='pending'""",
                (_now(), callout_id),
            ).rowcount,
            component="callout_delivery",
        )
        return bool(changed)
    finally:
        connection.close()


def mark_callout_access_mention_result(callout_id, *, sent, error=None):
    connection = _open_database()
    try:
        status = "sent" if sent else "failed"
        run_write_transaction(
            connection, "mark_callout_access_mention_result",
            lambda: connection.execute(
                """UPDATE automatic_callouts
                SET access_mention_status=?,access_mention_error=?,updated_at=?
                WHERE id=? AND access_mention_status='sending'""",
                (status, None if sent else str(error or "send_failed")[:500],
                 _now(), callout_id),
            ),
            component="callout_delivery",
        )
    finally:
        connection.close()


def get_pending_test_only_callout_access_mentions(limit=25):
    """Return durable role-mention work for delivered TEST ONLY callouts."""
    connection = _open_database()
    try:
        return [dict(row) for row in connection.execute(
            """SELECT id,mint,discord_channel_id,discord_message_id
            FROM test_only_callouts
            WHERE delivery_status='sent' AND access_mention_status='pending'
            ORDER BY id LIMIT ?""",
            (max(1, int(limit)),),
        )]
    finally:
        connection.close()


def mark_test_only_callout_access_mention_sending(callout_id):
    connection = _open_database()
    try:
        changed, _ = run_write_transaction(
            connection, "mark_test_only_callout_access_mention_sending",
            lambda: connection.execute(
                """UPDATE test_only_callouts
                SET access_mention_status='sending',access_mention_error=NULL,
                    updated_at=?
                WHERE id=? AND delivery_status='sent'
                  AND access_mention_status='pending'""",
                (_now(), callout_id),
            ).rowcount,
            component="callout_delivery",
        )
        return bool(changed)
    finally:
        connection.close()


def mark_test_only_callout_access_mention_result(
    callout_id, *, sent, error=None
):
    connection = _open_database()
    try:
        status = "sent" if sent else "failed"
        run_write_transaction(
            connection, "mark_test_only_callout_access_mention_result",
            lambda: connection.execute(
                """UPDATE test_only_callouts
                SET access_mention_status=?,access_mention_error=?,updated_at=?
                WHERE id=? AND access_mention_status='sending'""",
                (status, None if sent else str(error or "send_failed")[:500],
                 _now(), callout_id),
            ),
            component="callout_delivery",
        )
    finally:
        connection.close()


def _enqueue_callout_thesis(connection, callout_id):
    now = _now()
    connection.execute(
        """INSERT OR IGNORE INTO callout_thesis_jobs
        (callout_id,status,attempts,created_at,updated_at)
        SELECT id,'queued',0,?,? FROM automatic_callouts
        WHERE id=? AND delivery_status='sent'
          AND stage='post-migration'""",
        (now, now, callout_id),
    )


def _callout_thesis_storage(metric_set):
    if metric_set == "MAIN":
        return (
            "automatic_callouts",
            "callout_thesis_jobs",
            "callout_eligibility_decisions",
        )
    if metric_set == "TEST ONLY":
        return (
            "test_only_callouts",
            "test_only_callout_thesis_jobs",
            "test_only_callout_eligibility_decisions",
        )
    raise ValueError(f"Unknown callout metric set: {metric_set!r}")


def _enqueue_test_only_callout_thesis(connection, callout_id):
    now = _now()
    connection.execute(
        """INSERT OR IGNORE INTO test_only_callout_thesis_jobs
        (callout_id,status,attempts,created_at,updated_at)
        SELECT id,'queued',0,?,? FROM test_only_callouts
        WHERE id=? AND delivery_status='sent'
          AND stage='post-migration'""",
        (now, now, callout_id),
    )


def reconcile_callout_thesis_jobs(limit=100, metric_set="MAIN"):
    """Repair missing jobs and boundedly recover persisted validation failures."""
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        raise ValueError("Thesis reconciliation limit must be a positive integer.")
    callout_table, job_table, _ = _callout_thesis_storage(metric_set)
    connection = _open_database()
    try:
        missing_jobs = connection.execute(
            f"""SELECT c.id FROM {callout_table} c
            WHERE c.delivery_status='sent'
              AND c.stage='post-migration'
              AND c.narrative_status<>'generated'
              AND NOT EXISTS (
                  SELECT 1 FROM {job_table} j
                  WHERE j.callout_id=c.id
              )
            ORDER BY c.id LIMIT ?""",
            (limit,),
        ).fetchall()
        failed_jobs = connection.execute(
            f"""SELECT j.callout_id,j.recovery_count,j.last_error
            FROM {job_table} j
            JOIN {callout_table} c ON c.id=j.callout_id
            WHERE j.status='failed' AND j.recovery_count<?
              AND c.delivery_status='sent'
              AND c.stage='post-migration'
              AND c.narrative_status<>'generated'
            ORDER BY j.callout_id LIMIT ?""",
            (CALLOUT_THESIS_MAX_RECOVERIES, limit),
        ).fetchall()
        recoverable_jobs = []
        for row in failed_jobs:
            error = _decoded_json(row["last_error"])
            diagnostics = (
                error.get("diagnostics")
                if isinstance(error, dict) else None
            )
            if not isinstance(diagnostics, dict):
                continue
            if (
                diagnostics.get("provider_code") == "json_validate_failed"
                or diagnostics.get("local_failure_type")
                in {"output_validation", "json_parse"}
                or diagnostics.get("error_type") == "JSONDecodeError"
            ):
                recoverable_jobs.append(
                    (row["callout_id"], row["recovery_count"])
                )
        if not missing_jobs and not recoverable_jobs:
            return 0

        now = _now()
        retry_at = (
            datetime.now(UTC)
            + timedelta(seconds=CALLOUT_THESIS_RETRY_SECONDS)
        ).isoformat()

        def reconcile():
            inserted = connection.execute(
                f"""INSERT OR IGNORE INTO {job_table}
                (callout_id,status,attempts,recovery_count,created_at,updated_at)
                SELECT c.id,'queued',0,0,?,?
                FROM {callout_table} c
                WHERE c.delivery_status='sent'
                  AND c.stage='post-migration'
                  AND c.narrative_status<>'generated'
                  AND NOT EXISTS (
                      SELECT 1 FROM {job_table} j
                      WHERE j.callout_id=c.id
                  )
                ORDER BY c.id LIMIT ?""",
                (now, now, limit),
            )
            recovered = 0
            for callout_id, recovery_count in recoverable_jobs:
                cursor = connection.execute(
                    f"""UPDATE {job_table}
                    SET status='retry',attempts=0,
                        recovery_count=recovery_count+1,
                        next_attempt_at=?,lease_until=NULL,updated_at=?
                    WHERE callout_id=? AND status='failed'
                      AND recovery_count=?""",
                    (retry_at, now, callout_id, recovery_count),
                )
                recovered += cursor.rowcount
            return inserted.rowcount, recovered

        (inserted, recovered), _ = run_write_transaction(
            connection,
            "reconcile_callout_thesis_jobs",
            reconcile,
            component="callout_thesis",
        )
        if inserted:
            LOGGER.warning(
                "Reconciled missing callout thesis jobs count=%s metric_set=%s.",
                inserted,
                metric_set,
            )
        if recovered:
            LOGGER.warning(
                "Requeued recoverable callout thesis validation failures "
                "count=%s next_attempt_at=%s metric_set=%s.",
                recovered,
                retry_at,
                metric_set,
            )
        return inserted + recovered
    finally:
        connection.close()


def mark_callout_console_printed(callout_id):
    """Record a queued callout after it was printed in the local terminal."""
    connection = _open_database()
    try:
        def persist_printed():
            cursor = connection.execute(
            """UPDATE automatic_callouts
            SET delivery_status='sent',last_error=NULL,updated_at=?
            WHERE id=? AND delivery_status='queued'
              AND stage='post-migration'""",
            (_now(), callout_id),
            )
            if cursor.rowcount:
                _enqueue_callout_thesis(connection, callout_id)
            return cursor
        cursor, _ = run_write_transaction(
            connection, "mark_callout_console_printed", persist_printed,
            component="callout_delivery",
        )
        return cursor.rowcount == 1
    finally:
        connection.close()


def process_next_callout_thesis_job(metric_set="MAIN"):
    """Claim and process one durable post-delivery thesis job."""
    if not configured_groq_api_keys():
        # Keep queued work untouched while Groq is paused; it can resume when
        # Groq is enabled again.
        return False
    callout_table, job_table, decision_table = _callout_thesis_storage(
        metric_set
    )
    reconcile_callout_thesis_jobs(metric_set=metric_set)
    connection = _open_database()
    try:
        now = datetime.now(UTC)
        now_text = now.isoformat()
        def claim_next_job():
            job = connection.execute(
                f"""SELECT callout_id,attempts,recovery_count
                FROM {job_table}
                WHERE attempts < ?
                  AND EXISTS (
                      SELECT 1 FROM {callout_table} c
                      WHERE c.id={job_table}.callout_id
                        AND c.delivery_status='sent'
                        AND c.stage='post-migration'
                  )
                  AND (
                      (status IN ('queued','retry')
                       AND (next_attempt_at IS NULL OR next_attempt_at<=?))
                      OR (status='running' AND lease_until<=?)
                  )
                ORDER BY callout_id LIMIT 1""",
                (CALLOUT_THESIS_MAX_ATTEMPTS, now_text, now_text),
            ).fetchone()
            if job is None:
                return None
            callout_id = job["callout_id"]
            attempt = job["attempts"] + 1
            lease_until = (
                now + timedelta(seconds=CALLOUT_THESIS_LEASE_SECONDS)
            ).isoformat()
            connection.execute(
                f"""UPDATE {job_table}
                SET status='running',attempts=?,next_attempt_at=NULL,
                    lease_until=?,updated_at=? WHERE callout_id=?""",
                (attempt, lease_until, now_text, callout_id),
            )
            callout = connection.execute(
                f"""SELECT mint,snapshot_id,callout_ts,assessment_json,
                    decision_features_json,
                    EXISTS (
                        SELECT 1 FROM {decision_table} d
                        WHERE d.snapshot_id={callout_table}.snapshot_id
                          AND d.mint={callout_table}.mint
                          AND d.stage='post-migration'
                          AND d.decision_status='ELIGIBLE'
                    ) AS eligibility_passed
                """
                f"FROM {callout_table} "
                "WHERE id=? AND delivery_status='sent' "
                "AND stage='post-migration'",
                (callout_id,),
            ).fetchone()
            if callout is None:
                connection.execute(
                    f"""UPDATE {job_table}
                    SET status='failed',lease_until=NULL,
                        last_error='callout_not_delivered',updated_at=?
                    WHERE callout_id=?""",
                    (_now(), callout_id),
                )
                return {"callout_id": callout_id, "terminal": True}
            configured_keys = configured_groq_api_keys()
            if not configured_keys:
                updated_at = _now()
                connection.execute(
                    f"""UPDATE {job_table}
                    SET status='failed',lease_until=NULL,
                        last_error='no_configured_groq_api_keys',updated_at=?
                    WHERE callout_id=?""",
                    (updated_at, callout_id),
                )
                connection.execute(
                    f"""UPDATE {callout_table} SET narrative_status='failed',
                        updated_at=? WHERE id=?""",
                    (updated_at, callout_id),
                )
                return {
                    "callout_id": callout_id,
                    "terminal": True,
                    "missing_api_keys": True,
                }
            _, reasoning_model = configured_groq_models()
            api_key = next_configured_groq_api_key(
                connection, "post_callout_thesis",
                model=reasoning_model,
                estimated_tokens=3500,
            )
            if api_key is None:
                # Keys exist but are cooling down from observed quota/auth
                # responses. Keep the durable job recoverable without burning
                # one of its provider-call attempts.
                next_times = [
                    groq_next_eligible_at(
                        connection, reasoning_model, 3500
                    ),
                ]
                next_times = [value for value in next_times if value]
                next_key_at = max(next_times) if next_times else None
                retry_at = next_key_at
                if retry_at is None:
                    retry_at = (now + timedelta(seconds=60)).isoformat()
                connection.execute(
                    f"""UPDATE {job_table} SET status='retry',
                       attempts=?,next_attempt_at=?,lease_until=NULL,
                       last_error='groq_keys_temporarily_unavailable',updated_at=?
                       WHERE callout_id=?""",
                    (job["attempts"], retry_at, _now(), callout_id),
                )
                return {"callout_id": callout_id, "deferred": True}
            return {
                "callout_id": callout_id,
                "attempt": attempt,
                "previous_attempts": job["attempts"],
                "recovery_count": job["recovery_count"],
                "callout": callout,
                "api_key": api_key,
            }

        claim, _ = run_write_transaction(
            connection,
            "claim_callout_thesis_job",
            claim_next_job,
            component="callout_thesis",
            max_attempts=3,
            base_delay=0.1,
        )
        if claim is None:
            return False
        callout_id = claim["callout_id"]
        if claim.get("deferred"):
            return callout_id
        if claim.get("terminal"):
            if claim.get("missing_api_keys"):
                LOGGER.error(
                    "Post-callout thesis job failed callout_id=%s: "
                    "no Groq API keys are configured.",
                    callout_id,
                )
            return callout_id
        attempt = claim["attempt"]
        previous_attempts = claim.get("previous_attempts", attempt - 1)
        recovery_count = claim.get("recovery_count", 0)
        callout = claim["callout"]
        api_key = claim["api_key"]

        try:
            stored_assessment = _decoded_json(
                callout["assessment_json"]
            )
            stored_assessment = (
                stored_assessment if isinstance(stored_assessment, dict) else {}
            )
            stored_features = _decoded_json(
                callout["decision_features_json"]
            )
            stored_features = (
                stored_features if isinstance(stored_features, dict) else {}
            )
            x_social_evidence = stored_assessment.get("x_social_evidence")
            if not isinstance(x_social_evidence, dict):
                x_social_evidence = stored_features.get("x_social_evidence")
            if (
                not isinstance(x_social_evidence, dict)
                or x_social_evidence.get("status") != "available"
            ):
                retry_evidence = _collect_callout_x_social_evidence(
                    connection, callout["mint"], callout["callout_ts"]
                )
                if retry_evidence.get("status") == "available":
                    x_social_evidence = retry_evidence
                    stored_assessment["x_social_evidence"] = retry_evidence
                    LOGGER.info(
                        "Collected X social evidence for post-callout thesis "
                        "callout_id=%s posts=%s.",
                        callout_id,
                        len(retry_evidence.get("posts", [])),
                    )
                else:
                    LOGGER.info(
                        "Post-callout X social evidence unavailable "
                        "callout_id=%s reason=%s.",
                        callout_id,
                        retry_evidence.get("failure_reason", "unknown"),
                    )
            # Social evidence is advisory and collected only after delivery;
            # it cannot delay or veto the deterministic callout.
            thesis = generate_token_thesis(
                connection,
                callout["mint"],
                snapshot_id=callout["snapshot_id"],
                groq_api_key=api_key,
                external_social_evidence=stored_assessment.get(
                    "x_social_evidence", x_social_evidence
                ) or x_social_evidence,
                callout_evidence=_decoded_json(
                    callout["decision_features_json"]
                ),
                eligibility_passed=bool(callout["eligibility_passed"]),
                groq_client=_get_groq_client(
                    api_key, timeout_seconds=CALLOUT_THESIS_TIMEOUT_SECONDS
                ),
            )
        except Exception as error:
            diagnostics = (
                error.diagnostics
                if isinstance(error, SocialAnalysisError) else {}
            )
            if not isinstance(diagnostics, dict):
                diagnostics = {}
            diagnostics = dict(diagnostics)
            if diagnostics.get("http_status") == 401:
                diagnostics["key_specific_retryable"] = (
                    len(configured_groq_api_keys()) > 1
                )
                diagnostics["retryable"] = diagnostics[
                    "key_specific_retryable"
                ]
            if diagnostics.get("http_status") == 429:
                diagnostics["retryable"] = True
                # Social extraction may fail before thesis generation and does
                # not own the Hunter DB connection. Persist its per-key 429
                # here, alongside thesis failures, before deferring the job.
                if (
                    diagnostics.get("stage") != "token metrics thesis"
                    and not diagnostics.get("quota_state_recorded")
                ):
                    try:
                        run_write_transaction(
                            connection,
                            "record_groq_failure_post_callout",
                            lambda: record_groq_failure(
                                connection, api_key, diagnostics,
                                diagnostics.get("model"),
                            ),
                            component="callout_thesis",
                            max_attempts=3,
                            base_delay=0.1,
                        )
                    except Exception as observer_error:
                        LOGGER.warning(
                            "Groq quota cooldown persistence failed stage=post_callout "
                            "error_type=%s.", type(observer_error).__name__,
                        )
            diagnostics.setdefault(
                "api_key_slot", configured_groq_api_key_slot(api_key)
            )
            retry_delay = _retry_delay_from_diagnostics(
                diagnostics, attempt
            )
            validation_failure = (
                diagnostics.get("provider_code") == "json_validate_failed"
                or diagnostics.get("local_failure_type") == "output_validation"
                or diagnostics.get("error_type") == "JSONDecodeError"
            )
            if diagnostics.get("provider_code") == "json_validate_failed":
                diagnostics.setdefault(
                    "validation_stage", "provider JSON-mode validation"
                )
            elif diagnostics.get("local_failure_type") == "output_validation":
                diagnostics.setdefault(
                    "validation_stage",
                    diagnostics.get("stage", "thesis output validation"),
                )
            rate_limited = diagnostics.get("http_status") == 429
            quota_deferred = (
                diagnostics.get("error_type") == "quota_capacity_unavailable"
                or diagnostics.get("local_failure_type") == "quota_reservation"
            )
            exhausted_attempts = (
                attempt >= CALLOUT_THESIS_MAX_ATTEMPTS
                or retry_delay is None
            )
            can_recover_validation = (
                validation_failure
                and recovery_count < CALLOUT_THESIS_MAX_RECOVERIES
            )
            final_attempt = (
                exhausted_attempts and not can_recover_validation
            ) and not rate_limited and not quota_deferred
            recover_validation = (
                exhausted_attempts and can_recover_validation
                and not rate_limited and not quota_deferred
            )
            retry_at = diagnostics.get("retry_at") if quota_deferred else None
            if quota_deferred and not retry_at:
                retry_at = groq_next_eligible_at(
                    connection, configured_groq_models()[1]
                )
            if quota_deferred and not retry_at:
                retry_at = (datetime.now(UTC) + timedelta(seconds=60)).isoformat()
            next_attempt_at = (
                retry_at if quota_deferred else (
                    datetime.now(UTC)
                    + timedelta(seconds=retry_delay)
                ).isoformat()
                if not final_attempt else None
            )
            if recover_validation:
                LOGGER.warning(
                    "Scheduling bounded thesis validation recovery "
                    "callout_id=%s recovery=%s/%s validation_stage=%s.",
                    callout_id,
                    recovery_count + 1,
                    CALLOUT_THESIS_MAX_RECOVERIES,
                    diagnostics.get("validation_stage")
                    or diagnostics.get("stage", "unknown"),
                )
            error_details = _callout_thesis_error_json(
                error, diagnostics
            )
            def persist_failure():
                connection.execute(
                    f"""UPDATE {job_table}
                    SET status=?,next_attempt_at=?,lease_until=NULL,
                        attempts=?,recovery_count=recovery_count+?,
                        last_error=?,updated_at=? WHERE callout_id=?""",
                    (
                        "failed" if final_attempt else "retry",
                        next_attempt_at,
                        0 if recover_validation else attempt,
                        int(recover_validation),
                        error_details,
                        _now(),
                        callout_id,
                    ),
                )
                if rate_limited or quota_deferred:
                    connection.execute(
                        f"UPDATE {job_table} SET attempts=? WHERE callout_id=?",
                        (previous_attempts, callout_id),
                    )
                if final_attempt:
                    connection.execute(
                        f"""UPDATE {callout_table}
                        SET narrative_status='failed',updated_at=?
                        WHERE id=?""",
                        (_now(), callout_id),
                    )

            run_write_transaction(
                connection,
                "persist_callout_thesis_failure",
                persist_failure,
                component="callout_thesis",
                max_attempts=3,
                base_delay=0.1,
            )
            LOGGER.warning(
                "Post-callout thesis attempt %s/%s failed for callout_id=%s "
                "(%s): %s",
                attempt,
                CALLOUT_THESIS_MAX_ATTEMPTS,
                callout_id,
                type(error).__name__,
                error_details,
                exc_info=not isinstance(error, SocialAnalysisError),
            )
            return callout_id

        assessment = _decoded_json(callout["assessment_json"])
        if not isinstance(assessment, dict):
            assessment = {}
        assessment["groq_post_callout_thesis"] = thesis
        updated_at = _now()
        def persist_success():
            connection.execute(
                f"""UPDATE {callout_table}
                SET assessment_json=?,narrative_status='generated',updated_at=?
                WHERE id=? AND delivery_status='sent'""",
                (_json(assessment), updated_at, callout_id),
            )
            connection.execute(
                f"""UPDATE {job_table}
                SET status='completed',lease_until=NULL,result_json=?,
                    last_error=NULL,updated_at=? WHERE callout_id=?""",
                (_json(thesis), updated_at, callout_id),
            )

        run_write_transaction(
            connection,
            "persist_callout_thesis_success",
            persist_success,
            component="callout_thesis",
            max_attempts=3,
            base_delay=0.1,
        )
        LOGGER.info(
            "Post-callout thesis generated for callout_id=%s "
            "from snapshot_id=%s metric_set=%s.",
            callout_id,
            callout["snapshot_id"],
            metric_set,
        )
        return callout_id
    finally:
        connection.close()


def get_pending_callout_thesis_message_updates(limit=25):
    connection = _open_database()
    try:
        updates = []
        fields = (
            "id,mint,stage,snapshot_id,callout_ts,entry_mcap,entry_price,"
            "entry_liquidity_usd,pair_address,dex_id,decision_features_json,"
            "assessment_json,narrative_status,delivery_status,"
            "discord_message_id,thesis_message_updated"
        )
        for metric_set in ("MAIN", "TEST ONLY"):
            callout_table, job_table, _ = _callout_thesis_storage(metric_set)
            rows = connection.execute(
                f"""SELECT {fields},? AS metric_set
                FROM {callout_table} c
                JOIN {job_table} j ON j.callout_id=c.id
                WHERE c.delivery_status='sent'
                  AND c.discord_message_id IS NOT NULL
                  AND c.thesis_message_updated=0
                  AND j.status IN ('completed','failed')
                ORDER BY c.id LIMIT ?""",
                (metric_set, limit),
            )
            updates.extend(dict(row) for row in rows)
        return sorted(
            updates,
            key=lambda row: (row["id"], row["metric_set"]),
        )[:limit]
    finally:
        connection.close()


def get_callout_thesis_result(callout_id, metric_set="MAIN"):
    callout_table, _, _ = _callout_thesis_storage(metric_set)
    connection = _open_database()
    try:
        row = connection.execute(
            f"""SELECT assessment_json,narrative_status,mint,entry_mcap
            FROM {callout_table} WHERE id=?""",
            (callout_id,),
        ).fetchone()
        if row is None:
            return None
        assessment = _decoded_json(row["assessment_json"])
        if not isinstance(assessment, dict):
            assessment = {}
        result = assessment.get("groq_post_callout_thesis")
        return {
            **(
                result if isinstance(result, dict)
                else {"status": row["narrative_status"]}
            ),
            "callout_mint": row["mint"],
            "entry_mcap": row["entry_mcap"],
        }
    finally:
        connection.close()


def mark_callout_thesis_message_updated(
    callout_id, failed=False, metric_set="MAIN"
):
    callout_table, _, _ = _callout_thesis_storage(metric_set)
    connection = _open_database()
    try:
        run_write_transaction(
            connection,
            "mark_callout_thesis_message_updated",
            lambda: connection.execute(
                f"""UPDATE {callout_table}
                SET thesis_message_updated=?,updated_at=?
                WHERE id=?""",
                (2 if failed else 1, _now(), callout_id),
            ),
            component="callout_delivery",
        )
    finally:
        connection.close()


def mark_callout_delivery_error(callout_id, error, retryable=False):
    connection = _open_database()
    try:
        status = "queued" if retryable else "delivery_uncertain"
        retry_at = (
            (datetime.now(UTC) + timedelta(seconds=DELIVERY_RETRY_SECONDS)).isoformat()
            if retryable else None
        )
        run_write_transaction(
            connection,
            "mark_callout_delivery_error",
            lambda: connection.execute(
                """UPDATE automatic_callouts
                SET delivery_status=?,next_attempt_at=?,last_error=?,updated_at=?
                WHERE id=? AND delivery_status='sending'""",
                (status, retry_at, str(error)[:500], _now(), callout_id),
            ),
            component="callout_delivery",
        )
    finally:
        connection.close()


def get_pending_callout_outcome_updates():
    connection = _open_database()
    try:
        return [
            dict(row)
            for row in connection.execute(
                """SELECT * FROM automatic_callouts
                WHERE delivery_status='sent'
                  AND discord_message_id IS NOT NULL
                  AND TRIM(discord_message_id)<>''
                  AND outcome_status IN (
                      'win','loss','timeout','insufficient_coverage'
                  )
                  AND outcome_message_updated=0
                ORDER BY id LIMIT 25"""
            )
        ]
    finally:
        connection.close()


def mark_callout_outcome_message_updated(callout_id, failed=False):
    connection = _open_database()
    try:
        run_write_transaction(
            connection,
            "mark_callout_outcome_message_updated",
            lambda: connection.execute(
                """UPDATE automatic_callouts
                SET outcome_message_updated=?,updated_at=? WHERE id=?""",
                (2 if failed else 1, _now(), callout_id),
            ),
            component="callout_delivery",
        )
    finally:
        connection.close()


def callout_digest():
    connection = _open_database()
    try:
        recent = [
            dict(row)
            for row in connection.execute(
                """SELECT * FROM automatic_callouts
                WHERE delivery_status='sent'
                AND CASE WHEN json_valid(outcome_config_json)=1
                         THEN json_extract(outcome_config_json,'$.rule_id')
                    END=?
                ORDER BY callout_ts DESC,id DESC LIMIT 5""",
                (CALLOUT_OUTCOME_RULE_ID,),
            )
        ]
        all_outcome_callouts = [
            dict(row)
            for row in connection.execute(
                """SELECT * FROM automatic_callouts
                WHERE delivery_status='sent'
                  AND CASE WHEN json_valid(outcome_config_json)=1
                           THEN json_extract(outcome_config_json,'$.rule_id')
                      END=?
                ORDER BY callout_ts DESC,id DESC""",
                (CALLOUT_OUTCOME_RULE_ID,),
            )
        ]
        cohort = all_outcome_callouts
        outcomes = connection.execute(
            """SELECT outcome_status,COUNT(*) AS count,
                      AVG(outcome_return_pct) AS average_return_pct
            FROM automatic_callouts
            WHERE delivery_status='sent'
              AND CASE WHEN json_valid(outcome_config_json)=1
                       THEN json_extract(outcome_config_json,'$.rule_id')
                  END=?
            GROUP BY outcome_status""",
            (CALLOUT_OUTCOME_RULE_ID,),
        ).fetchall()
        outcome_counts = {
            row["outcome_status"]: row
            for row in outcomes
        }
        resolved_count = sum(
            outcome_counts.get(status, {"count": 0})["count"]
            for status in ("win", "loss", "timeout")
        )
        return_count = sum(
            outcome_counts.get(status, {"count": 0})["count"]
            for status in ("win", "loss", "timeout")
            if outcome_counts.get(status, {"average_return_pct": None})[
                "average_return_pct"
            ] is not None
        )
        average_return = (
            sum(
                outcome_counts[status]["average_return_pct"]
                * outcome_counts[status]["count"]
                for status in ("win", "loss", "timeout")
                if status in outcome_counts
                and outcome_counts[status]["average_return_pct"] is not None
            ) / return_count
            if return_count
            else None
        )
        migration_latencies = []
        for row in all_outcome_callouts:
            callout_time = _profile_time(row.get("callout_ts"))
            if callout_time is None:
                continue
            migration = connection.execute(
                """SELECT observed_at FROM token_lifecycle_observations
                WHERE mint=? AND source='pumpportal'
                  AND launchpad='pump.fun'
                  AND status='MIGRATED_CONFIRMED'
                  AND migration_signature IS NOT NULL
                  AND datetime(observed_at)<=datetime(?)
                ORDER BY datetime(observed_at) DESC,snapshot_id DESC LIMIT 1""",
                (row.get("mint"), row.get("callout_ts")),
            ).fetchone()
            migration_time = _profile_time(migration[0]) if migration else None
            if migration_time is not None and migration_time <= callout_time:
                migration_latencies.append(
                    (callout_time - migration_time).total_seconds()
                )
        migration_latencies.sort()
        p95_index = max(0, math.ceil(0.95 * len(migration_latencies)) - 1)
        outcome_stats = {
            "wins": outcome_counts.get("win", {"count": 0})["count"],
            "losses": outcome_counts.get("loss", {"count": 0})["count"],
            "timeouts": outcome_counts.get("timeout", {"count": 0})["count"],
            "insufficient_coverage": outcome_counts.get(
                "insufficient_coverage", {"count": 0}
            )["count"],
            "pending": outcome_counts.get("pending", {"count": 0})["count"],
            "resolved": resolved_count,
            "win_rate_pct": (
                outcome_counts.get("win", {"count": 0})["count"]
                / resolved_count * 100
                if resolved_count
                else None
            ),
            "average_24h_outcome_return_pct": average_return,
            "median_migration_to_callout_seconds": (
                statistics.median(migration_latencies)
                if migration_latencies else None
            ),
            "p95_migration_to_callout_seconds": (
                migration_latencies[p95_index]
                if migration_latencies else None
            ),
            "callout_speed_sample_count": len(migration_latencies),
        }
        return recent, None, outcome_stats, all_outcome_callouts
    finally:
        connection.close()
