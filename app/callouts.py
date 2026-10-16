import json
import logging
import math
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

from app.token_filters import (
    ObservedField,
    OverallStatus,
    evaluate_profile,
)
from app.db import (
    DB_PATH,
    SQLITE_RUNTIME_BUSY_TIMEOUT_MS,
    initialize_callout_schema,
)
from app.thesis import MAX_MARKET_EVIDENCE_AGE, build_candidate_thesis
from app.token_creation import is_solana_public_key
from app.token_analysis import (
    METRIC_GROUPS,
    _pairing_context,
    _authority_resolution,
    load_token_analysis,
)


ROOT = Path(__file__).resolve().parents[1]
UTC = timezone.utc
SCAN_BATCH_SIZE = 1000
DELIVERY_RETRY_SECONDS = 30
LOGGER = logging.getLogger(__name__)
LEGACY_CALLOUT_OUTCOME_RULE_ID = "price_1_2x_within_120m_v1"
CALLOUT_OUTCOME_RULE_ID = "market_cap_1_2x_within_24h_v2"
CALLOUT_OUTCOME_WINDOW_MINUTES = 1440
LEGACY_CALLOUT_PEAK_WINDOW_MINUTES = 240
CALLOUT_PEAK_WINDOW_MINUTES = 1440
CALLOUT_HIGH_VOLUME_TO_MARKET_CAP_PREFERENCE = 1.7
CALLOUT_FEE_MAX_AGE = timedelta(hours=25)


def _now():
    return datetime.now(UTC).isoformat()


def _row_value(row, key, default=None):
    keys = row.keys() if hasattr(row, "keys") else row
    return row[key] if key in keys else default


def _json(value):
    return json.dumps(
        value, ensure_ascii=True, separators=(",", ":"), allow_nan=False
    )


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
        "target_multiple": 1.2,
        "window_minutes": CALLOUT_OUTCOME_WINDOW_MINUTES,
        "max_gap_minutes": 10,
        "peak_window_minutes": CALLOUT_PEAK_WINDOW_MINUTES,
    }


def _resolve_legacy_callout_outcome(callout, observations, now, config):
    entry_time = _profile_time(callout["callout_ts"])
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
    max_gap = timedelta(minutes=max_gap_minutes)
    previous_time = entry_time
    peak_market_cap = None
    last_time = None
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
            return "insufficient_coverage", None, observed_time.isoformat()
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
        or window_end - last_time > max_gap
    ):
        return "insufficient_coverage", None, now.isoformat()

    peak_return_pct = (peak_market_cap / entry_market_cap - 1) * 100
    outcome = (
        "win"
        if peak_market_cap >= entry_market_cap * target_multiple
        else "loss"
    )
    return outcome, peak_return_pct, window_end.isoformat()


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
    if rule_id == CALLOUT_OUTCOME_RULE_ID:
        return _resolve_24h_callout_outcome(
            callout, observations, now, config
        )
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


def _read_rule(stage=None):
    path = ROOT / "config" / "frozen_rule_b.json"
    with path.open(encoding="utf-8") as source:
        rule = json.load(source)
    if rule.get("group") != "pool" or not isinstance(
        rule.get("conditions"), list
    ):
        raise ValueError("frozen_rule_b.json must describe a pool rule.")
    return rule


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
            reason = (
                "liquidity_missing" if field == "liquidity_usd"
                else "buy_ratio_missing_or_stale"
                if field == "buy_ratio_h24" else f"{field}_missing_or_stale"
            )
            checks[field] = {
                "status": "UNSUPPORTED",
                "observed_value": actual,
                "required": {"operator": operator, "value": expected},
                "reason": reason,
            }
            continue
        passed = _matches_rule(
            {"conditions": [condition]}, {field: actual}
        )
        if not passed:
            reason = (
                "liquidity_below_minimum" if field == "liquidity_usd"
                else "buy_ratio_below_minimum"
                if field == "buy_ratio_h24" else f"{field}_below_minimum"
            )
        else:
            reason = "configured_threshold_satisfied"
        checks[field] = {
            "status": "PASS" if passed else "FAIL",
            "observed_value": actual,
            "required": {"operator": operator, "value": expected},
            "reason": reason,
        }
    return checks


def _persist_eligibility_decision(connection, snapshot, stage, checks):
    if connection is None or snapshot.get("id") is None:
        return
    flattened_statuses = []
    for item in checks.values():
        if not isinstance(item, dict):
            continue
        flattened_statuses.append(item.get("status"))
        criteria = item.get("criteria")
        if isinstance(criteria, dict):
            flattened_statuses.extend(
                criterion.get("status")
                for criterion in criteria.values()
                if isinstance(criterion, dict)
            )
    status = (
        "ELIGIBLE"
        if all(
            value in {"PASS", "NOT_CONFIGURED", "ELIGIBLE"}
            for value in flattened_statuses
        )
        else "INELIGIBLE"
    )
    connection.execute(
        """INSERT INTO callout_eligibility_decisions
        (snapshot_id,mint,stage,decision_status,checks_json,evaluated_at)
        VALUES (?,?,?,?,?,?)
        ON CONFLICT(snapshot_id) DO UPDATE SET
            mint=excluded.mint,stage=excluded.stage,
            decision_status=excluded.decision_status,
            checks_json=excluded.checks_json,
            evaluated_at=excluded.evaluated_at""",
        (
            snapshot["id"], snapshot.get("mint") or "", stage, status,
            _json(checks), _now(),
        ),
    )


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
    ):
        return None
    try:
        evidence = json.loads(snapshot.get("lifecycle_evidence_json") or "{}")
    except (TypeError, json.JSONDecodeError):
        return None
    if source != "pumpportal":
        return None
    if snapshot.get("lifecycle_launchpad") != "pump.fun":
        return None
    if status == "MIGRATED_CONFIRMED":
        verified, _ = _verified_migration_evidence(snapshot, evidence)
        if verified:
            return "post-migration"
    return None


def _verified_migration_evidence(snapshot, evidence):
    """Validate an exact-mint migration event from PumpPortal's live feed."""
    if not isinstance(evidence, dict):
        return False, "invalid_migration_evidence"
    event = evidence.get("event")
    signature = snapshot.get("lifecycle_migration_signature")
    destination_pool = snapshot.get("lifecycle_destination_pool")
    if (
        evidence.get("pumpportal_migration_event") is not True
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
        return False, "pumpportal_migration_event_missing_or_mismatched"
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
    return True, "verified_pumpportal_migration_event"


def _filter_profile_for_stage(stage):
    if stage != "post-migration":
        raise ValueError(f"Unsupported callout stage: {stage!r}")
    return "post_bond"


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
        (snapshot.get("mint"), snapshot.get("ts")),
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
    value = _number(row["risk_fee_total"])
    observed_at = row["observed_at"]
    observed_time = _profile_time(observed_at)
    snapshot_time = _profile_time(snapshot.get("ts"))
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


def _filter_profile_observation(
    row, snapshot, fee_observation=None, authority_evidence=None
):
    market_as_of = _market_data_is_as_of(snapshot)
    market_unavailable = (
        None if market_as_of
        else "Market source timestamp is missing, invalid, non-UTC, or later "
        "than the snapshot decision cutoff."
    )
    observation = {
        "mint": snapshot.get("mint"),
        "as_of": snapshot.get("ts"),
        "authority_evidence": authority_evidence,
        "market_cap_usd": ObservedField(
            snapshot["market_cap_usd"],
            observed_at=snapshot.get("market_source_ts"),
            unavailable_reason=market_unavailable,
        ),
        "global_fees_paid_sol": fee_observation or ObservedField(
            None,
            unavailable_reason=(
                "Solana Tracker risk.fees.total is unavailable; the "
                "configured 5-unit minimum cannot be evaluated."
            ),
        ),
    }
    social_value = snapshot["has_social"]
    if social_value == 1:
        observation["has_social"] = 1
    elif social_value == 0:
        social_evidence = None
        if isinstance(snapshot["raw_json"], str):
            try:
                pair = json.loads(snapshot["raw_json"])
            except json.JSONDecodeError:
                pair = None
            info = pair.get("info") if isinstance(pair, dict) else None
            if isinstance(info, dict):
                socials = info.get("socials")
                websites = info.get("websites")
                if (
                    isinstance(socials, list)
                    and isinstance(websites, list)
                ):
                    social_evidence = not socials and not websites
        if social_evidence is False:
            observation["has_social"] = 1
        elif social_evidence is True:
            observation["has_social"] = 0
        else:
            observation["has_social"] = ObservedField(
                0,
                unavailable_reason=(
                    "Stored has_social is false, but this snapshot lacks "
                    "complete social/websites evidence to distinguish no "
                    "links from missing metadata."
                ),
            )
    else:
        observation["has_social"] = ObservedField(
            social_value,
            unavailable_reason=(
                "Stored has_social is NULL or unavailable; social presence "
                "cannot be established."
            ),
        )

    return observation


def _filter_profile_allows_snapshot(connection, row, snapshot, stage):
    market_cap = _number(snapshot.get("market_cap_usd"))
    checks = {
        "verified_pumpportal_migration": {
            "status": "PASS",
            "observed_value": "verified by scanner stage gate",
        },
        "hard_market_cap_minimum": {
            "status": (
                "UNSUPPORTED" if market_cap is None
                else "PASS" if market_cap >= 20_000 else "FAIL"
            ),
            "observed_value": market_cap,
            "required": {"operator": ">=", "value_usd": 20_000},
            "source": "snapshots.market_cap_usd",
            "reason": (
                "market_cap_missing" if market_cap is None
                else "market_cap_below_minimum" if market_cap < 20_000
                else "configured_threshold_satisfied"
            ),
        },
    }
    mint = snapshot.get("mint")
    if connection is not None and isinstance(mint, str):
        excluded = connection.execute(
            "SELECT 1 FROM candidate_tracking_exclusions WHERE mint=?",
            (mint,),
        ).fetchone()
        if excluded is not None:
            checks["candidate_tracking_exclusion"] = {
                "status": "FAIL", "reason": "mint_is_explicitly_excluded"
            }
            _persist_eligibility_decision(connection, snapshot, stage, checks)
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
        _persist_eligibility_decision(connection, snapshot, stage, checks)
        LOGGER.warning(
            "Hunter filter profile blocked snapshot_id=%s profile=%s "
            "status=BLOCKED pairing_status=%s checks=%s",
            snapshot.get("id"),
            _filter_profile_for_stage(stage),
            pairing.get("pairing_status", "unknown"),
            _json(checks),
        )
        return False
    profile_name = _filter_profile_for_stage(stage)
    authority_evidence = _authority_resolution(
        connection,
        snapshot.get("mint"),
        snapshot.get("ts"),
    )
    evaluation = evaluate_profile(
        profile_name,
        _filter_profile_observation(
            row,
            snapshot,
            _tracker_fee_observation(connection, snapshot),
            authority_evidence,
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
    rule = _read_rule(stage)
    frozen_results = _mandatory_rule_checks(rule, _rule_values(snapshot))
    checks["frozen_rule"] = {
        "name": rule.get("name"),
        "status": (
            "PASS" if all(
                result["status"] == "PASS"
                for result in frozen_results.values()
            ) else "FAIL"
        ),
        "criteria": frozen_results,
    }
    eligible = (
        evaluation.status is OverallStatus.ELIGIBLE
        and checks["hard_market_cap_minimum"]["status"] == "PASS"
        and checks["frozen_rule"]["status"] == "PASS"
    )
    _persist_eligibility_decision(connection, snapshot, stage, checks)
    if not eligible:
        LOGGER.warning(
            "Hunter filter profile blocked snapshot_id=%s profile=%s "
            "status=%s checks=%s frozen_rule_checks=%s criteria=%s",
            snapshot.get("id"),
            _filter_profile_for_stage(stage),
            "INELIGIBLE" if evaluation.status is OverallStatus.INELIGIBLE else "BLOCKED",
            _json(checks["profile"].get("criteria", {})),
            _json(checks["frozen_rule"].get("criteria", {})),
            _json(checks),
        )
        return False
    return True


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
    for window in ("m5", "h1", "h6", "h24"):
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
    kol_complete = kol.get("coverage_complete") is True
    kol_direction = (
        1 if kol_count >= 7 else 0 if kol_count >= 2
        else -1 if kol_count < 2 and kol_complete else None
    ) if isinstance(kol_count, int) and not isinstance(kol_count, bool) and kol_count >= 0 else None
    groups.append(_directional_group("tracked_kol_wallet_buys_24h", [(
        f"distinct_wallets={kol_count}",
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
    elif percentage <= 10:
        bundler_direction = 1
        bundler_label = "safe"
    elif 11 <= percentage <= 29:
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
        generate_groq_thesis=True,
    )
    analysis = thesis["token_analysis"]
    narrative_analysis = thesis["narrative_analysis"]
    assessment = _assessment(analysis, narrative_analysis)
    assessment["groq_narrative_thesis"] = thesis.get("groq_narrative_thesis", {
        "status": "unavailable",
        "reason": "Groq narrative analysis was not available.",
    })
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
            "lifecycle_evidence": lifecycle_evidence,
            "pairing_context": analysis.get("pairing_context", {}),
            # Preserve the legacy payload key without forwarding the
            # ambiguous historical snapshots.mcap value.
            "mcap": snapshot.get("market_cap_usd"),
        },
        "metrics": analysis.get("metrics", {}),
        "security_observation": security_observation,
        "coverage": analysis.get("coverage", {}),
        "narrative_analysis": narrative_analysis,
        "eligibility_rules": {
            "verified_pump_fun_migration_required": True,
            "market_cap_usd_minimum": 20_000,
            "risk_fees_total_sol_proxy_minimum": 5,
            "at_least_one_social_link_required": True,
            "mint_authority_must_be_verified_absent": True,
            "freeze_authority_must_be_verified_absent": True,
        },
        "social_links": _social_links_before(
            connection, snapshot["mint"], snapshot["ts"]
        ),
    }
    return features, assessment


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


def _open_database():
    if not DB_PATH.is_file():
        raise FileNotFoundError(f"Hunter database not found: {DB_PATH}")
    connection = sqlite3.connect(
        DB_PATH, timeout=SQLITE_RUNTIME_BUSY_TIMEOUT_MS / 1000
    )
    connection.row_factory = sqlite3.Row
    connection.execute(
        f"PRAGMA busy_timeout = {SQLITE_RUNTIME_BUSY_TIMEOUT_MS}"
    )
    return connection


def initialize_callouts():
    connection = _open_database()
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
        initialize_callout_schema(connection)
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
        connection.commit()
    finally:
        connection.close()


def scan_new_snapshots():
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
                      {pairing_columns_sql},{market_source_ts_sql},s.mcap,
                      s.market_cap_usd,s.fdv_usd,s.price_usd,s.liquidity_usd,
                      s.buys_h24,s.sells_h24,s.txns_h24,
                      s.pair_created_at_ms,s.has_social,s.raw_json,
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
            LEFT JOIN token_lifecycle_observations lo ON lo.snapshot_id=s.id
            WHERE s.id > ? OR EXISTS (
                SELECT 1 FROM callout_snapshot_rechecks r
                WHERE r.snapshot_id=s.id
                  AND (r.next_attempt_at IS NULL
                       OR datetime(r.next_attempt_at)<=datetime(?))
            )
            ORDER BY s.id
            LIMIT ?""",
            (state[0], _now(), SCAN_BATCH_SIZE),
        ).fetchall()
        if not rows:
            return 0

        outcome_config = None
        inserted = 0
        freshness_cutoff = datetime.now(UTC) - timedelta(minutes=3)
        for row in rows:
            try:
                snapshot = dict(row)
                if snapshot["found"] != 1:
                    continue
                try:
                    snapshot_time = datetime.fromisoformat(
                        snapshot["ts"].replace("Z", "+00:00")
                    )
                    if snapshot_time.tzinfo is None:
                        snapshot_time = snapshot_time.replace(tzinfo=UTC)
                except (AttributeError, ValueError):
                    if snapshot["id"] <= state[0]:
                        connection.execute(
                            "DELETE FROM callout_snapshot_rechecks WHERE snapshot_id=?",
                            (row["id"],),
                        )
                    continue
                if snapshot_time < freshness_cutoff:
                    if snapshot["id"] <= state[0]:
                        connection.execute(
                            "DELETE FROM callout_snapshot_rechecks WHERE snapshot_id=?",
                            (row["id"],),
                        )
                    continue
                if row["lifecycle_observed_at"] is None:
                    continue
                stage = _stage(snapshot)
                if snapshot.get("mint") is None or stage is None:
                    continue
                if stage != "post-migration":
                    continue
                if not _filter_profile_allows_snapshot(
                    connection, row, snapshot, stage
                ):
                    continue
                features, assessment = _snapshot_features(connection, row)
                if outcome_config is None:
                    outcome_config = _load_callout_outcome_config()
                timestamp = snapshot["ts"]
                now = _now()
                cursor = connection.execute(
                    """INSERT OR IGNORE INTO automatic_callouts
                    (mint,stage,snapshot_id,callout_ts,entry_mcap,entry_price,
                     entry_liquidity_usd,pair_address,dex_id,
                     decision_features_json,assessment_json,narrative_status,
                     delivery_status,performance_cursor_snapshot_id,
                     peak_mcap,peak_mcap_ts,peak_price,peak_price_ts,
                     outcome_config_json,outcome_status,created_at,updated_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?, 'queued',?,?,?,?,?, ?,
                            'pending',?,?)""",
                    (
                        snapshot["mint"],
                        stage,
                        snapshot["id"],
                        timestamp,
                        snapshot["market_cap_usd"],
                        snapshot["price_usd"],
                        snapshot["liquidity_usd"],
                        snapshot["pair_address"],
                        snapshot["dex_id"],
                        _json(features),
                        _json(assessment),
                        "unavailable",
                        snapshot["id"],
                        None,
                        None,
                        None,
                        None,
                        _json(outcome_config),
                        now,
                        now,
                    ),
                )
                inserted += cursor.rowcount
            except Exception as error:
                is_recheck = row["id"] <= state[0]
                if is_recheck:
                    connection.execute(
                        """UPDATE callout_snapshot_rechecks
                        SET attempts=attempts+1,last_error=?,
                            next_attempt_at=datetime('now','+1 minute')
                        WHERE snapshot_id=?""",
                        (str(error)[:500], row["id"]),
                    )
                    LOGGER.exception(
                        "Callout snapshot recheck failed snapshot_id=%s mint=%s",
                        row["id"], row["mint"],
                    )
                    continue
                raise
            else:
                if row["id"] <= state[0]:
                    connection.execute(
                        "DELETE FROM callout_snapshot_rechecks WHERE snapshot_id=?",
                        (row["id"],),
                    )
        _advance_callout_scan_state(
            connection, max(row["id"] for row in rows if row["id"] > state[0])
            if any(row["id"] > state[0] for row in rows)
            else state[0]
        )
        _update_observed_peaks(connection)
        connection.commit()
        return inserted
    finally:
        connection.close()


def _advance_callout_scan_state(connection, last_snapshot_id):
    connection.commit()
    connection.execute(
        """UPDATE automatic_callout_scan_state
        SET last_snapshot_id=MAX(last_snapshot_id,?),updated_at=? WHERE id=1""",
        (last_snapshot_id, _now()),
    )
    connection.commit()


def _update_observed_peaks(connection, now=None):
    callouts = connection.execute(
        """SELECT id,mint,snapshot_id,callout_ts,pair_address,
                  performance_cursor_snapshot_id,peak_mcap,peak_mcap_ts,
                  peak_price,peak_price_ts,peak_window_elapsed,
                  outcome_config_json
        FROM automatic_callouts"""
    ).fetchall()
    now = now or datetime.now(UTC)
    for callout in callouts:
        if callout["peak_window_elapsed"]:
            continue
        entry_time = _profile_time(callout["callout_ts"])
        if entry_time is None:
            continue
        config = _decoded_json(callout["outcome_config_json"])
        peak_window_minutes = (
            _number(config.get("peak_window_minutes"))
            if isinstance(config, dict) else LEGACY_CALLOUT_PEAK_WINDOW_MINUTES
        )
        if peak_window_minutes is None or peak_window_minutes <= 0:
            continue
        peak_window_end = entry_time + timedelta(
            minutes=peak_window_minutes
        )
        rows = connection.execute(
            """SELECT id,ts,found,pair_address,mcap,market_cap_usd,price_usd
            FROM snapshots
            WHERE mint=? AND id>?
            ORDER BY id""",
            (
                callout["mint"],
                callout["performance_cursor_snapshot_id"],
            ),
        ).fetchall()
        cursor_id = callout["performance_cursor_snapshot_id"]
        peak_mcap = callout["peak_mcap"]
        peak_mcap_ts = callout["peak_mcap_ts"]
        peak_price = callout["peak_price"]
        peak_price_ts = callout["peak_price_ts"]
        for row in rows:
            cursor_id = row["id"]
            if (
                row["found"] != 1
                or row["pair_address"] != callout["pair_address"]
            ):
                continue
            observed_time = _profile_time(row["ts"])
            if (
                observed_time is None
                or observed_time <= entry_time
                or observed_time > peak_window_end
                or observed_time > now
            ):
                continue
            mcap = _number(row["market_cap_usd"])
            price = _number(row["price_usd"])
            if (
                mcap is not None
                and mcap > 0
                and (peak_mcap is None or mcap > peak_mcap)
            ):
                peak_mcap, peak_mcap_ts = mcap, row["ts"]
            if (
                price is not None
                and price > 0
                and (peak_price is None or price > peak_price)
            ):
                peak_price, peak_price_ts = price, row["ts"]
        peak_window_elapsed = int(now >= peak_window_end)
        if (
            cursor_id != callout["performance_cursor_snapshot_id"]
            or peak_window_elapsed != callout["peak_window_elapsed"]
        ):
            connection.execute(
                """UPDATE automatic_callouts
                SET performance_cursor_snapshot_id=?,peak_mcap=?,
                    peak_mcap_ts=?,peak_price=?,peak_price_ts=?,
                    peak_window_elapsed=?,updated_at=?
                WHERE id=?""",
                (
                    cursor_id, peak_mcap, peak_mcap_ts, peak_price,
                    peak_price_ts, peak_window_elapsed, _now(), callout["id"],
                ),
            )
    _update_callout_outcomes(connection)


def _update_callout_outcomes(connection, now=None):
    now = now or datetime.now(UTC)
    pending = connection.execute(
        """SELECT id,mint,snapshot_id,callout_ts,entry_mcap,entry_price,pair_address,
                  outcome_config_json
        FROM automatic_callouts
        WHERE outcome_status='pending'
          AND CASE WHEN json_valid(outcome_config_json)=1
                   THEN json_extract(outcome_config_json,'$.rule_id')
              END IN (?,?)""",
        (CALLOUT_OUTCOME_RULE_ID, LEGACY_CALLOUT_OUTCOME_RULE_ID),
    ).fetchall()
    for callout in pending:
        observations = connection.execute(
            """SELECT id,ts,found,pair_address,price_usd,market_cap_usd
            FROM snapshots
            WHERE mint=? AND id>?
            ORDER BY id""",
            (callout["mint"], callout["snapshot_id"]),
        ).fetchall()
        outcome, reward_pct, resolved_ts = _resolve_callout_outcome(
            callout, observations, now
        )
        if outcome == "pending":
            continue
        connection.execute(
            """UPDATE automatic_callouts
            SET outcome_status=?,outcome_return_pct=?,outcome_resolved_ts=?,
                updated_at=?
            WHERE id=? AND outcome_status='pending'""",
            (
                outcome,
                reward_pct,
                resolved_ts,
                _now(),
                callout["id"],
            ),
        )


def get_queued_callouts(limit=25):
    connection = _open_database()
    try:
        _update_observed_peaks(connection)
        connection.commit()
        return [
            dict(row)
            for row in connection.execute(
                """SELECT * FROM automatic_callouts
                WHERE delivery_status='queued'
                  AND stage='post-migration'
                  AND (next_attempt_at IS NULL OR next_attempt_at<=?)
                ORDER BY id LIMIT ?""",
                (_now(), limit),
            )
        ]
    finally:
        connection.close()


def mark_callout_sending(callout_id, channel_id):
    connection = _open_database()
    try:
        cursor = connection.execute(
            """UPDATE automatic_callouts
            SET delivery_status='sending',delivery_attempts=delivery_attempts+1,
                discord_channel_id=?,next_attempt_at=NULL,last_error=NULL,
                updated_at=?
            WHERE id=? AND delivery_status='queued'""",
            (str(channel_id), _now(), callout_id),
        )
        connection.commit()
        return cursor.rowcount == 1
    finally:
        connection.close()


def mark_callout_render_failed(callout_id):
    connection = _open_database()
    try:
        connection.execute(
            """UPDATE automatic_callouts
            SET delivery_status='failed',
                last_error='automatic_callout_embed_render_failed',
                updated_at=?
            WHERE id=? AND delivery_status='queued'""",
            (_now(), callout_id),
        )
        connection.commit()
    finally:
        connection.close()


def mark_callout_sent(callout_id, message_id):
    connection = _open_database()
    try:
        connection.execute(
            """UPDATE automatic_callouts
            SET delivery_status='sent',discord_message_id=?,last_error=NULL,
                updated_at=? WHERE id=? AND delivery_status='sending'""",
            (str(message_id), _now(), callout_id),
        )
        connection.commit()
    finally:
        connection.close()


def mark_callout_console_printed(callout_id):
    """Record a queued callout after it was printed in the local terminal."""
    connection = _open_database()
    try:
        cursor = connection.execute(
            """UPDATE automatic_callouts
            SET delivery_status='sent',last_error=NULL,updated_at=?
            WHERE id=? AND delivery_status='queued'""",
            (_now(), callout_id),
        )
        connection.commit()
        return cursor.rowcount == 1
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
        connection.execute(
            """UPDATE automatic_callouts
            SET delivery_status=?,next_attempt_at=?,last_error=?,updated_at=?
            WHERE id=? AND delivery_status='sending'""",
            (status, retry_at, str(error)[:500], _now(), callout_id),
        )
        connection.commit()
    finally:
        connection.close()


def _performance(row):
    entry_mcap = _number(row["entry_mcap"])
    peak_mcap = _number(row["peak_mcap"])
    if entry_mcap is not None and entry_mcap > 0 and peak_mcap is not None:
        return (peak_mcap / entry_mcap - 1) * 100, "market cap"
    return None, None


def get_pending_callout_peak_updates():
    connection = _open_database()
    try:
        return [
            dict(row)
            for row in connection.execute(
                """SELECT * FROM automatic_callouts
                WHERE delivery_status='sent'
                  AND peak_window_elapsed=1
                  AND peak_message_updated=0
                ORDER BY id LIMIT 25"""
            )
        ]
    finally:
        connection.close()


def mark_callout_peak_message_updated(callout_id, failed=False):
    connection = _open_database()
    try:
        connection.execute(
            """UPDATE automatic_callouts
            SET peak_message_updated=?,updated_at=? WHERE id=?""",
            (2 if failed else 1, _now(), callout_id),
        )
        connection.commit()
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
        connection.execute(
            """UPDATE automatic_callouts
            SET outcome_message_updated=?,updated_at=? WHERE id=?""",
            (2 if failed else 1, _now(), callout_id),
        )
        connection.commit()
    finally:
        connection.close()


def callout_digest():
    connection = _open_database()
    try:
        _update_observed_peaks(connection)
        connection.commit()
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
        reward_count = sum(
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
            ) / reward_count
            if reward_count
            else None
        )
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
            "average_peak_return_pct": average_return,
        }
        scored = [
            (performance, kind, row)
            for row in cohort
            if row.get("peak_window_elapsed")
            and row.get("outcome_status") in {"win", "loss"}
            for performance, kind in [_performance(row)]
            if performance is not None
        ]
        best = max(scored, key=lambda item: item[0]) if scored else None
        return recent, best, outcome_stats, all_outcome_callouts
    finally:
        connection.close()
