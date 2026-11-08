import json
import math
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, urlunsplit

from app.mint_authority import (
    compare_authority_evidence,
    latest_authority_claims,
    resolve_authority_evidence,
)
from app.pairing import build_pairing_context
from app.rugcheck_evidence import score_evidence, security_observation_status
from app.token_creation import is_solana_public_key


SOLANA_TRACKER_AUTHORITY_MAX_AGE = timedelta(hours=25)
KOL_HIGH_CONFIDENCE_MIN_BUYERS = 6
KOL_NORMAL_CONFIDENCE_MIN_BUYERS = 2


def kol_wallet_confidence_band(buyer_count):
    if (
        isinstance(buyer_count, bool)
        or not isinstance(buyer_count, int)
        or buyer_count < 0
    ):
        return "unavailable"
    if buyer_count >= KOL_HIGH_CONFIDENCE_MIN_BUYERS:
        return "high"
    if buyer_count >= KOL_NORMAL_CONFIDENCE_MIN_BUYERS:
        return "normal"
    return "low"


def _parse_timestamp(value):
    if value is None:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _solana_tracker_fee_observation(connection, mint, as_of):
    unavailable = {
        "source": "solana_tracker_token_info",
        "status": "not_observed",
        "risk_fee_total": None,
        "observed_at": None,
        "freshness": "unknown",
    }
    table = "solana_tracker_token_info_observations"
    if not _table_exists(connection, table):
        return unavailable
    columns = _columns(connection, table)
    required = {"mint", "observed_at", "status", "risk_fee_total"}
    if not required.issubset(columns):
        return {**unavailable, "status": "invalid_schema"}
    row = connection.execute(
        f"""SELECT status,risk_fee_total,observed_at
        FROM {table}
        WHERE mint=? AND datetime(observed_at)<=datetime(?)
        ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1""",
        (mint, as_of),
    ).fetchone()
    if row is None:
        return unavailable
    status, value, observed_at = row[0], row[1], row[2]
    observed = _parse_timestamp(observed_at)
    cutoff = _parse_timestamp(as_of)
    freshness = (
        "invalid" if observed is None or cutoff is None
        else "future" if observed > cutoff
        else "fresh"
        if cutoff - observed <= SOLANA_TRACKER_AUTHORITY_MAX_AGE
        else "stale"
    )
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < 0
    ):
        value = None
    return {
        "source": "solana_tracker_token_info",
        "status": status,
        "risk_fee_total": value,
        "observed_at": observed_at,
        "freshness": freshness,
    }


def _security_observation_status(
    http_status, report_parse_status, report_json_present,
    report_semantic_status=None,
):
    """Keep transport, decoding, identity and semantic states separate."""
    return security_observation_status(
        http_status, report_parse_status, report_semantic_status,
        report_json_present,
    )


def _authority_resolution(connection, mint, as_of, provider_fallback=None):
    direct, provider = latest_authority_claims(connection, mint, as_of)
    if isinstance(direct, dict) and direct.get("source") != "direct_rpc_getAccountInfo":
        direct = None
    provider = provider or provider_fallback
    comparison = compare_authority_evidence(direct, provider)
    previous = (
        direct.get("source_comparison") if isinstance(direct, dict) else None
    )
    if (
        isinstance(previous, dict)
        and previous.get("comparison_status") == "source_disagreement_unresolved"
    ):
        comparison["comparison_status"] = "source_disagreement_unresolved"
        comparison["disagreement_fields"] = sorted(set(
            comparison.get("disagreement_fields", [])
            + previous.get("disagreement_fields", [])
        ))
        comparison["historical_unresolved_conflicts"] = (
            previous.get("historical_unresolved_conflicts", []) + [previous]
        )
    resolved = resolve_authority_evidence(
        direct, provider, comparison, as_of=as_of
    )
    tracker_table = connection.execute(
        """SELECT 1 FROM sqlite_master
        WHERE type='table' AND name='solana_tracker_token_info_observations'"""
    ).fetchone()
    if tracker_table is None:
        return resolved
    tracker_columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(solana_tracker_token_info_observations)"
        )
    }
    required_tracker_columns = {
        "mint", "observed_at", "authority_status",
        "authority_evidence_json",
    }
    if not required_tracker_columns.issubset(tracker_columns):
        return resolved
    row = connection.execute(
        """SELECT observed_at,authority_status,authority_evidence_json
        FROM solana_tracker_token_info_observations
        WHERE mint=? AND authority_status='valid'
          AND datetime(observed_at)<=datetime(?)
        ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1""",
        (mint, as_of),
    ).fetchone()
    if row is None:
        return resolved
    try:
        evidence = json.loads(row["authority_evidence_json"])
    except (TypeError, json.JSONDecodeError):
        evidence = None
    try:
        observed_at = _parse_timestamp(row["observed_at"])
        as_of_time = _parse_timestamp(as_of)
    except (AttributeError, TypeError, ValueError):
        observed_at = None
        as_of_time = None
    freshness = (
        "invalid"
        if observed_at is None or as_of_time is None
        else "future"
        if observed_at > as_of_time
        else "fresh"
        if as_of_time - observed_at <= SOLANA_TRACKER_AUTHORITY_MAX_AGE
        else "stale"
    )
    fields = evidence.get("fields") if isinstance(evidence, dict) else None
    valid_fields = isinstance(fields, dict) and all(
        isinstance(fields.get(name), dict)
        and "address" in fields[name]
        and fields[name].get("status") in {"present", "absent"}
        and (
            fields[name].get("status") != "present"
            or is_solana_public_key(fields[name].get("address"))
        )
        and (
            fields[name].get("status") != "absent"
            or fields[name].get("address") is None
        )
        for name in ("mint_authority", "freeze_authority")
    )
    valid_evidence = (
        isinstance(evidence, dict)
        and evidence.get("source_kind") == "provider_reported"
        and evidence.get("source") == "solana_tracker_token_info"
        and evidence.get("mint") == mint
        and evidence.get("status") == "valid"
        and valid_fields
    )
    resolved["solana_tracker"] = {
        "source": "solana_tracker_token_info",
        "source_kind": "provider_reported",
        "mint": mint,
        "as_of": as_of,
        "observed_at": row["observed_at"],
        "freshness_status": freshness if valid_evidence else "invalid",
        "status": "valid" if valid_evidence else "invalid_observation",
        "fields": fields if valid_evidence else {},
        "pool_ids": evidence.get("pool_ids", [])
        if isinstance(evidence, dict) else [],
    }
    return resolved


def _solana_tracker_token_profile(connection, mint, as_of):
    table = "solana_tracker_token_info_observations"
    if not _table_exists(connection, table):
        return {
            "status": "not_collected",
            "mint": mint,
            "social_links": [],
            "social_links_status": "unknown",
            "source": "solana_tracker_token_info",
            "observed_at": None,
            "freshness": "unknown",
        }
    columns = _columns(connection, table)
    if not {"id", "mint", "observed_at", "token_profile_json"}.issubset(
        columns
    ):
        return {
            "status": "not_collected",
            "mint": mint,
            "social_links": [],
            "social_links_status": "unknown",
            "source": "solana_tracker_token_info",
            "observed_at": None,
            "freshness": "unknown",
        }
    row = connection.execute(
        f"""SELECT observed_at,token_profile_json
        FROM {table}
        WHERE mint=? AND token_profile_json IS NOT NULL
          AND datetime(observed_at)<=datetime(?)
        ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1""",
        (mint, as_of),
    ).fetchone()
    if row is None:
        return {
            "status": "not_observed",
            "mint": mint,
            "social_links": [],
            "social_links_status": "unknown",
            "source": "solana_tracker_token_info",
            "observed_at": None,
            "freshness": "unknown",
        }
    observed_at, profile_json = row
    try:
        profile = json.loads(profile_json) if profile_json else None
    except (TypeError, json.JSONDecodeError):
        profile = None
    if (
        not isinstance(profile, dict)
        or profile.get("mint") != mint
        or profile.get("status") not in {
            "available", "empty", "unavailable", "identity_mismatch",
        }
    ):
        return {
            "status": "invalid",
            "mint": mint,
            "social_links": [],
            "social_links_status": "unknown",
            "source": "solana_tracker_token_info",
            "observed_at": observed_at,
            "freshness": "invalid",
        }
    sanitized = {
        "status": profile["status"],
        "mint": mint,
        "name": (
            profile.get("name")[:120]
            if isinstance(profile.get("name"), str) else None
        ),
        "symbol": (
            profile.get("symbol")[:40]
            if isinstance(profile.get("symbol"), str) else None
        ),
        "description": (
            profile.get("description")[:1200]
            if isinstance(profile.get("description"), str) else None
        ),
        "image_url": (
            profile.get("image_url")[:1000]
            if isinstance(profile.get("image_url"), str)
            and profile.get("image_url").startswith("https://")
            else None
        ),
        "social_links": [],
        "social_links_status": (
            profile.get("social_links_status")
            if profile.get("social_links_status") in {
                "available", "unavailable", "unknown",
            } else "unknown"
        ),
        "source": "solana_tracker_token_info",
        "observed_at": observed_at,
    }
    raw_links = profile.get("social_links")
    if isinstance(raw_links, list):
        for link in raw_links[:8]:
            if not isinstance(link, dict):
                continue
            platform = link.get("platform")
            url = link.get("url")
            if not isinstance(platform, str) or not isinstance(url, str):
                continue
            try:
                parsed = urlsplit(url)
                if (
                    parsed.scheme != "https"
                    or not parsed.hostname
                    or parsed.username is not None
                    or parsed.password is not None
                ):
                    continue
            except ValueError:
                continue
            sanitized["social_links"].append({
                "platform": platform[:40],
                "url": urlunsplit((
                    "https", parsed.netloc, parsed.path, "", ""
                ))[:500],
            })
    try:
        observed_time = _parse_timestamp(observed_at)
        as_of_time = _parse_timestamp(as_of)
        if observed_time > as_of_time:
            freshness = "future"
            sanitized["status"] = "invalid"
        else:
            freshness = (
                "fresh"
                if as_of_time - observed_time
                <= SOLANA_TRACKER_AUTHORITY_MAX_AGE
                else "stale"
            )
    except (AttributeError, TypeError, ValueError, OverflowError):
        freshness = "invalid"
        sanitized["status"] = "invalid"
    sanitized["freshness"] = freshness
    return sanitized


METRIC_GROUPS = {
    "market": (
        "price_usd",
        "mcap",
        "market_cap_usd",
        "fdv_usd",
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
        "gt_buyers_m5",
        "gt_sellers_m5",
        "gt_buyers_h1",
        "gt_sellers_h1",
        "gt_buyers_h6",
        "gt_sellers_h6",
        "gt_buyers_h24",
        "gt_sellers_h24",
        "token_age_minutes",
        "pool_age_minutes",
        "pair_created_at_ms",
    ),
    "liquidity": (
        "liquidity_usd",
        "liquidity_to_market_cap",
        "liquidity_change_m5_pct",
        "liquidity_change_h1_pct",
        "liquidity_change_h6_pct",
        "liquidity_change_h24_pct",
    ),
    "momentum": (
        "price_return_m5_pct",
        "price_return_h1_pct",
        "price_return_h6_pct",
        "price_return_h24_pct",
        "volume_acceleration_m5_vs_h1",
        "volume_acceleration_h1_vs_h6",
        "volume_acceleration_h6_vs_h24",
        "volume_to_market_cap_h24",
        "price_volume_divergence_h1",
        "abnormal_price_jump_m5",
        "prolonged_flat_minutes",
    ),
    "volatility_and_drawdown": (
        "price_volatility_m5_pct",
        "price_volatility_h1_pct",
        "price_volatility_h6_pct",
        "price_volatility_h24_pct",
        "max_drawdown_m5_pct",
        "max_drawdown_h1_pct",
        "max_drawdown_h6_pct",
        "max_drawdown_h24_pct",
    ),
}

SNAPSHOT_FIELDS = tuple(
    dict.fromkeys(
        (
            "dex_id",
            "pair_address",
            "price_usd",
            "liquidity_usd",
            "market_source",
            "market_source_ts",
            "market_data_status",
            "market_coverage_json",
            "target_token_mint",
            "pair_created_at_ms",
            "base_token_mint",
            "base_token_symbol",
            "quote_token_mint",
            "quote_token_symbol",
            "quote_asset",
            "target_token_side",
            "pairing_status",
        )
        + tuple(
            field
            for fields in METRIC_GROUPS.values()
            for field in fields
            if field in {
                "mcap", "market_cap_usd", "fdv_usd", "volume_m5_usd",
                "volume_h1_usd", "volume_h6_usd", "volume_h24_usd",
                "price_change_m5_pct", "price_change_h1_pct",
                "price_change_h6_pct", "price_change_h24_pct", "buys_h1",
                "sells_h1", "buys_h6", "sells_h6", "txns_m5", "txns_h1",
                "txns_h6", "txns_h24", "token_age_minutes",
                "gt_buyers_m5", "gt_sellers_m5", "gt_buyers_h1",
                "gt_sellers_h1", "gt_buyers_h6", "gt_sellers_h6",
                "gt_buyers_h24", "gt_sellers_h24",
                "pool_age_minutes", "liquidity_usd",
                "liquidity_to_market_cap", "liquidity_change_m5_pct",
                "liquidity_change_h1_pct", "liquidity_change_h6_pct",
                "liquidity_change_h24_pct", "price_return_m5_pct",
                "price_return_h1_pct", "price_return_h6_pct",
                "price_return_h24_pct", "volume_acceleration_m5_vs_h1",
                "volume_acceleration_h1_vs_h6",
                "volume_acceleration_h6_vs_h24", "volume_to_market_cap_h24",
                "price_volume_divergence_h1", "abnormal_price_jump_m5",
                "prolonged_flat_minutes", "price_volatility_m5_pct",
                "price_volatility_h1_pct", "price_volatility_h6_pct",
                "price_volatility_h24_pct", "max_drawdown_m5_pct",
                "max_drawdown_h1_pct", "max_drawdown_h6_pct",
                "max_drawdown_h24_pct",
            }
        )
    )
)

def _table_exists(connection, name):
    return connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
        (name,),
    ).fetchone() is not None


def _columns(connection, table):
    if not _table_exists(connection, table):
        return set()
    return {
        row[1] for row in connection.execute(
            f"PRAGMA table_info({table})"
        )
    }


def _parse_json(value):
    if not isinstance(value, str):
        return None
    try:
        return json.loads(value)
    except ValueError:
        return None


def _snapshot_identity(raw_json, mint, pair_address):
    raw = _parse_json(raw_json)
    if not isinstance(raw, dict):
        raw = {}
    pair = raw.get("pair")
    if not isinstance(pair, dict):
        pair = {}
    base_token = raw.get("baseToken") or pair.get("baseToken")
    if not isinstance(base_token, dict):
        base_token = {}
    source_url = raw.get("url")
    if not isinstance(source_url, str):
        source_url = None
    if source_url:
        parsed = urlsplit(source_url)
        path = parsed.path.casefold()
        identifiers = (
            value.casefold()
            for value in (mint, pair_address)
            if isinstance(value, str) and value
        )
        if (
            parsed.scheme != "https"
            or parsed.hostname != "dexscreener.com"
            or not any(identifier in path for identifier in identifiers)
        ):
            source_url = None
    name = base_token.get("name")
    symbol = base_token.get("symbol")
    token_address = base_token.get("address")
    metadata_matches_mint = (
        not isinstance(token_address, str) or token_address == mint
    )
    chain_id = raw.get("chainId") or raw.get("chain") or raw.get("network")
    return {
        "token_name": (
            name
            if metadata_matches_mint and isinstance(name, str) and name.strip()
            else None
        ),
        "token_symbol": (
            symbol
            if metadata_matches_mint and isinstance(symbol, str) and symbol.strip()
            else None
        ),
        "base_token_mint": token_address,
        "metadata_matches_mint": metadata_matches_mint,
        "chain_id": (
            chain_id if isinstance(chain_id, str) and chain_id.strip() else None
        ),
        "source_url": source_url,
    }


def _pairing_context(snapshot_data, mint):
    raw = _parse_json(snapshot_data.get("raw_json"))
    context = build_pairing_context(mint, raw)
    stored = {
        field: snapshot_data.get(field)
        for field in (
            "pair_address", "dex_id", "target_token_mint",
            "base_token_mint", "base_token_symbol",
            "quote_token_mint", "quote_token_symbol", "quote_asset",
            "target_token_side", "pairing_status",
        )
    }
    if context is not None:
        for field in stored:
            if stored[field] is not None and stored[field] != context.get(field):
                return {
                    **context,
                    "pairing_status": "conflicting_persisted_pairing",
                    "stored_pairing": stored,
                }
        return context
    stored_context = build_pairing_context(
        mint,
        {
            "chainId": "solana",
            "pairAddress": snapshot_data.get("pair_address"),
            "dexId": snapshot_data.get("dex_id"),
            "baseToken": {
                "address": stored["base_token_mint"],
                "symbol": stored["base_token_symbol"],
            },
            "quoteToken": {
                "address": stored["quote_token_mint"],
                "symbol": stored["quote_token_symbol"],
            },
        },
    )
    if (
        stored_context is not None
        and stored["target_token_mint"] == mint
        and stored["pairing_status"] == "verified_exact_mint"
        and stored["target_token_side"] == stored_context["target_token_side"]
        and stored["quote_asset"] == stored_context["quote_asset"]
    ):
        return stored_context
    return {
        "pairing_status": "unavailable",
        "target_token_mint": mint,
        "pair_address": snapshot_data.get("pair_address"),
        "dex_id": snapshot_data.get("dex_id"),
        "base_token_mint": None,
        "base_token_symbol": None,
        "quote_token_mint": None,
        "quote_token_symbol": None,
        "quote_asset": None,
        "target_token_side": None,
        "metric_scope": {
            "price_usd": "unknown",
            "market_cap_usd": "unknown",
            "fdv_usd": "unknown",
            "price_change": "unknown",
            "price_return": "unknown",
            "price_volatility": "unknown",
            "max_drawdown": "unknown",
            "abnormal_price_jump": "unknown",
            "prolonged_flat_minutes": "unknown",
            "token_age_minutes": "token_specific",
            "pool_age_minutes": "pair_level",
            "liquidity_usd": "pair_level",
            "liquidity_change": "pair_level",
            "liquidity_to_market_cap": "unknown",
            "volume": "pair_level",
            "volume_acceleration": "pair_level",
            "volume_to_market_cap": "unknown",
            "transactions": "pair_level",
            "price_volume_divergence": "unknown",
        },
    }


def _collection_status(connection, snapshot_id):
    if not _table_exists(connection, "collection_status"):
        return {}
    rows = connection.execute(
        """SELECT provider, data_type, status, provider_observed_at,
                  coverage_start, coverage_end, pages_collected,
                  records_collected, details_json
        FROM collection_status WHERE snapshot_id = ? AND provider = 'dexscreener'
        ORDER BY provider, data_type""",
        (snapshot_id,),
    ).fetchall()
    return {
        f"{row[0]}:{row[1]}": {
            "status": row[2],
            "provider_observed_at": row[3],
            "coverage_start": row[4],
            "coverage_end": row[5],
            "pages_collected": row[6],
            "records_collected": row[7],
            "details": _parse_json(row[8]),
        }
        for row in rows
    }


def _status_for_group(group, metrics, market_status):
    fields = METRIC_GROUPS[group]
    present = [field for field in fields if metrics.get(field) is not None]
    missing = [field for field in fields if metrics.get(field) is None]
    if group in {
        "market", "liquidity", "momentum", "volatility_and_drawdown"
    }:
        status = market_status or "not_collected"
    else:
        status = "observed" if present else "unavailable"
    if status in {"complete", "observed"} and missing:
        status = "partial" if present else "unavailable"
    elif status in {"partial", "coverage_limited", "failed"} and not present:
        status = status if status in {"coverage_limited", "failed"} else "unavailable"
    elif not present and status not in {"failed", "coverage_limited"}:
        status = "unavailable"
    return {
        "status": status,
        "present_fields": present,
        "missing_fields": missing,
    }


def load_token_analysis(connection, mint, snapshot_id=None, evidence_as_of=None):
    """Load latest found snapshot analysis without modifying Hunter's database."""
    snapshot_columns = _columns(connection, "snapshots")
    required_snapshot_columns = {"id", "mint", "ts", "found"}
    if not required_snapshot_columns.issubset(snapshot_columns):
        if snapshot_columns:
            raise RuntimeError(
                "The snapshots table is missing required columns: "
                + ", ".join(sorted(required_snapshot_columns - snapshot_columns))
            )
        return {
            "mint": mint,
            "status": "no_snapshot_table",
            "metrics": {},
            "coverage": {},
        }
    requested = ["id", "mint", "ts", "found", "raw_json", *SNAPSHOT_FIELDS]
    selected = [field for field in dict.fromkeys(requested) if field in snapshot_columns]
    snapshot_sql = f"""SELECT {", ".join(f'"{field}"' for field in selected)}
        FROM snapshots WHERE mint = ? AND found = 1"""
    parameters = [mint]
    if snapshot_id is not None:
        snapshot_sql += " AND id = ?"
        parameters.append(snapshot_id)
    else:
        snapshot_sql += " ORDER BY ts DESC, id DESC LIMIT 1"
    snapshot = connection.execute(snapshot_sql, parameters).fetchone()
    if snapshot is None:
        return {
            "mint": mint,
            "status": "no_found_snapshot",
            "metrics": {},
            "coverage": {},
        }
    snapshot_data = dict(zip(selected, snapshot))
    snapshot_id = snapshot_data["id"]
    evidence_as_of = evidence_as_of or snapshot_data["ts"]
    pairing = _pairing_context(snapshot_data, mint)
    identity = _snapshot_identity(
        snapshot_data.get("raw_json"),
        mint,
        snapshot_data.get("pair_address"),
    )
    metrics = {
        field: snapshot_data.get(field)
        for fields in METRIC_GROUPS.values()
        for field in fields
    }
    pro_buyer_observation = None
    if _table_exists(connection, "pro_buyer_observations"):
        row = connection.execute(
            """SELECT qualified_wallet_count,source,observed_at,status
            FROM pro_buyer_observations WHERE mint=?
            AND datetime(observed_at)<=datetime(?)
            ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1""",
            (mint, snapshot_data["ts"]),
        ).fetchone()
        if row:
            pro_buyer_observation = dict(zip(
                ("qualified_wallet_count", "source", "observed_at", "status"),
                row,
            ))
            if pro_buyer_observation["status"] == "observed":
                metrics["pro_buyer_count"] = pro_buyer_observation["qualified_wallet_count"]
    if pro_buyer_observation is None:
        pro_buyer_observation = {
            "qualified_wallet_count": None,
            "source": None,
            "observed_at": None,
            "status": "unavailable_no_wallet_trade_observations",
        }
    else:
        observed_at = pro_buyer_observation.get("observed_at")
        snapshot_time = _parse_timestamp(snapshot_data["ts"])
        observed_time = _parse_timestamp(observed_at) if observed_at else None
        if observed_time is None or snapshot_time is None:
            pro_buyer_observation["status"] = "invalid"
        elif snapshot_time - observed_time > timedelta(hours=24):
            pro_buyer_observation["status"] = "stale"
        elif pro_buyer_observation["status"] == "observed":
            metrics["pro_buyer_count"] = pro_buyer_observation["qualified_wallet_count"]
    snapshot_time = _parse_timestamp(snapshot_data["ts"])
    if _table_exists(connection, "kol_wallet_trade_observations"):
        if snapshot_time is not None:
            lower_bound = (snapshot_time - timedelta(hours=24)).isoformat()
            trade_rows = connection.execute(
                """SELECT t.wallet,t.side,t.provider_timestamp,w.name
                FROM kol_wallet_trade_observations t
                LEFT JOIN tracked_kol_wallets w ON w.address=t.wallet
                WHERE t.mint=? AND datetime(t.provider_timestamp)<=datetime(?)
                  AND datetime(t.provider_timestamp)>=datetime(?)
                ORDER BY datetime(t.provider_timestamp),t.id""",
                (mint, snapshot_data["ts"], lower_bound),
            ).fetchall()
            last_by_wallet = {}
            for wallet, side, timestamp, name in trade_rows:
                last_by_wallet[wallet] = {
                    "wallet": wallet, "name": name, "side": side,
                    "observed_at": timestamp,
                }
            buyers = {
                wallet for wallet, side, _timestamp, _name in trade_rows
                if side == "buy"
            }
            last_activity = max(
                (row[2] for row in trade_rows), default=None
            )
            stream_state = connection.execute(
                "SELECT status,connected_since,updated_at FROM kol_wallet_stream_state WHERE id=1"
            ).fetchone() if _table_exists(connection, "kol_wallet_stream_state") else None
            if buyers or trade_rows:
                observation_status = "partial_live_history"
            elif stream_state and stream_state[0] == "connected":
                observation_status = "partial_live_history_zero_observed"
            else:
                observation_status = "unavailable_no_wallet_trade_observations"
            kol_observation = {
                "distinct_buyer_count": len(buyers) if observation_status.startswith("partial_live_history") else None,
                "last_activity_at": last_activity,
                "last_activity_by_wallet": sorted(
                    last_by_wallet.values(), key=lambda item: item["observed_at"]
                ),
                "status": observation_status,
                "coverage_complete": False,
                "window_hours": 24,
                "holding_status": "unknown_not_fetched",
                "source": "solana_tracker_datastream_wallet_transactions",
            }
            if kol_observation["distinct_buyer_count"] is not None:
                metrics["pro_buyer_count"] = len(buyers)
        else:
            kol_observation = {
                "distinct_buyer_count": None,
                "last_activity_at": None,
                "last_activity_by_wallet": [],
                "status": "invalid_snapshot_time",
                "coverage_complete": False,
                "window_hours": 24,
                "holding_status": "unknown_not_fetched",
                "source": "solana_tracker_datastream_wallet_transactions",
            }
    else:
        kol_observation = {
            "distinct_buyer_count": None,
            "last_activity_at": None,
            "last_activity_by_wallet": [],
            "status": "unavailable_no_wallet_trade_observations",
            "coverage_complete": False,
            "window_hours": 24,
            "holding_status": "unknown_not_fetched",
            "source": None,
        }
    kol_observation["confidence_band"] = kol_wallet_confidence_band(
        kol_observation["distinct_buyer_count"]
    )
    bundler_observation = {
        "status": "unavailable",
        "count": None,
        "total_balance": None,
        "total_percentage": None,
        "observed_at": None,
        "source": "solana_tracker_token_info",
    }
    if _table_exists(connection, "solana_tracker_token_info_observations"):
        tracker_columns = _columns(connection, "solana_tracker_token_info_observations")
        required = {"mint", "observed_at", "bundler_status", "bundler_count",
                    "bundler_total_balance", "bundler_total_percentage"}
        if required.issubset(tracker_columns):
            row = connection.execute(
                """SELECT bundler_status,bundler_count,bundler_total_balance,
                          bundler_total_percentage,observed_at
                FROM solana_tracker_token_info_observations
                WHERE mint=? AND datetime(observed_at)<=datetime(?)
                ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1""",
                (mint, snapshot_data["ts"]),
            ).fetchone()
            if row is not None:
                bundler_observation.update(dict(zip(
                    ("status", "count", "total_balance", "total_percentage", "observed_at"),
                    row,
                )))
                observed_time = _parse_timestamp(row[4])
                if observed_time is None or snapshot_time is None:
                    bundler_observation["status"] = "invalid"
                elif snapshot_time - observed_time > timedelta(hours=25):
                    bundler_observation["status"] = "stale"
    # ``mcap`` is a legacy column whose historical values may have been
    # populated from FDV. Keep the compatibility key, but expose only the
    # structured market-cap field to analysis consumers.
    metrics["mcap"] = metrics.get("market_cap_usd")
    market_coverage = _parse_json(snapshot_data.get("market_coverage_json"))
    market_coverage = (
        market_coverage if isinstance(market_coverage, dict) else {}
    )

    collection_status = _collection_status(connection, snapshot_id)
    security = {}
    if _table_exists(connection, "security_observations"):
        security_columns = _columns(connection, "security_observations")
        wanted = (
            "observed_at", "http_status", "report_parse_status",
            "report_semantic_status", "report_freshness_status",
            "report_validation_json", "source_timestamp", "source_timestamp_field",
            "authority_evidence_json", "lp_lock_evidence_json",
            "risks_json", "top_holders_json",
            "score", "score_normalised",
            "rugged", "mint_authority_active", "freeze_authority_active",
            "creator", "creator_balance_pct", "total_holders",
            "total_market_liquidity", "total_lp_providers", "graph_insiders",
            "insider_holders_in_top20", "pool_held_pct", "top1_nonpool_pct",
            "top5_nonpool_pct", "top10_nonpool_pct", "danger_risk_count",
            "warn_risk_count", "creator_tokens_count", "launchpad",
        )
        available = [field for field in wanted if field in security_columns]
        if available:
            report_json_presence = (
                "CASE WHEN so.report_json IS NOT NULL THEN 1 ELSE 0 END "
                "AS report_json_present"
                if "report_json" in security_columns
                else "NULL AS report_json_present"
            )
            rows = connection.execute(
                f"""SELECT so.id, s.ts,
                          {", ".join(f'so."{field}"' for field in available)},
                          {report_json_presence}
                FROM security_observations AS so
                JOIN snapshots AS s ON s.id = so.snapshot_id
                WHERE s.mint = ?
                  AND datetime(s.ts) <= datetime(?)
                  AND datetime(so.observed_at) <= datetime(?)""",
                (mint, evidence_as_of, evidence_as_of),
            ).fetchall()
            analysis_time = _parse_timestamp(evidence_as_of)
            eligible = []
            for row in rows:
                observation_id, snapshot_ts, *values = row
                observed = dict(zip(available, values[:len(available)]))
                observed["report_json_present"] = values[len(available)]
                observed_at = _parse_timestamp(observed.get("observed_at"))
                attached_at = _parse_timestamp(snapshot_ts)
                if (
                    observed_at is not None
                    and attached_at is not None
                    and observed_at <= analysis_time
                    and attached_at <= analysis_time
                ):
                    eligible.append(
                        (observed_at, observation_id, observed)
                    )
            if eligible:
                security = max(eligible, key=lambda item: item[:2])[2]
    rugcheck_observation_present = bool(security)
    provider_fallback = _parse_json(security.pop("authority_evidence_json", None))
    if (
        security.get("report_semantic_status") not in {"valid", "partial"}
        or security.get("report_freshness_status") in {"invalid", "future"}
    ):
        provider_fallback = None
    resolved = _authority_resolution(
        connection, mint, evidence_as_of, provider_fallback
    )
    security["authority_evidence"] = resolved
    security["authority_history"] = {
        "status": "unavailable",
        "reason": "authority_history_provider_retired",
        "events": [],
    }
    security_status = (
        _security_observation_status(
            security.get("http_status"),
            security.get("report_parse_status"),
            security.get("report_json_present"),
            security.get("report_semantic_status"),
        )
        if rugcheck_observation_present else "not_observed"
    )
    security_freshness_status = (
        security.get("report_freshness_status", "unknown")
        if rugcheck_observation_present else "not_observed"
    )
    if security_status == "partial":
        validation = _parse_json(security.get("report_validation_json"))
        invalid_fields = (
            validation.get("invalid_fields", [])
            if isinstance(validation, dict) else []
        )
        invalid_columns = {
            "score": ("score",),
            "score_normalised": ("score_normalised",),
            "creatorBalance": ("creator_balance_pct",),
            "totalHolders": ("total_holders",),
            "totalMarketLiquidity": ("total_market_liquidity",),
            "totalLPProviders": ("total_lp_providers",),
            "graphInsidersDetected": ("graph_insiders",),
            "rugged": ("rugged",),
            "risks": ("danger_risk_count", "warn_risk_count", "risks_json"),
            "topHolders": (
                "insider_holders_in_top20", "pool_held_pct",
                "top1_nonpool_pct", "top5_nonpool_pct", "top10_nonpool_pct",
                "top_holders_json",
            ),
        }
        if isinstance(invalid_fields, list):
            for invalid_field in invalid_fields:
                for column in invalid_columns.get(invalid_field, ()):
                    security[column] = None
    if security_status not in {"observed", "partial"} or security_freshness_status in {
        "invalid", "future"
    }:
        for field in (
            "score", "score_normalised", "rugged", "mint_authority_active",
            "freeze_authority_active", "creator", "creator_balance_pct",
            "total_holders", "total_market_liquidity", "total_lp_providers",
            "graph_insiders", "insider_holders_in_top20", "pool_held_pct",
            "top1_nonpool_pct", "top5_nonpool_pct", "top10_nonpool_pct",
            "danger_risk_count", "warn_risk_count", "creator_tokens_count",
            "launchpad", "risks_json", "top_holders_json",
        ):
            security[field] = None
    validation = _parse_json(security.get("report_validation_json"))
    security["score_evidence"] = score_evidence(
        security.get("score"),
        security.get("score_normalised"),
        validation,
        security_status,
        security_freshness_status,
    )
    security["risk_level_semantics"] = (
        "RugCheck provider labels; the published schema defines no level enum or interpretation"
    )
    for field, column in (
        ("mint_authority", "mint_authority_active"),
        ("freeze_authority", "freeze_authority_active"),
    ):
        field_state = resolved["fields"][field]
        security[column] = (
            1 if field_state["current_status"] == "present"
            else 0 if field_state["current_status"] == "absent"
            else None
        )

    migration = {}
    if _table_exists(connection, "token_lifecycle_observations"):
        lifecycle_columns = _columns(
            connection, "token_lifecycle_observations"
        )
        required_lifecycle_fields = {
            "snapshot_id", "mint", "observed_at", "source", "launchpad",
            "status", "migration_signature", "destination_pool",
            "evidence_json",
        }
        if required_lifecycle_fields.issubset(lifecycle_columns):
            row = connection.execute(
                """SELECT observed_at, source, launchpad, status,
                          migration_signature, destination_pool, evidence_json
                FROM token_lifecycle_observations
                WHERE snapshot_id=? AND mint=?
                  AND source IN ('pumpportal','dexscreener_pumpswap')
                  AND launchpad='pump.fun'
                  AND status='MIGRATED_CONFIRMED'
                  AND (migration_signature IS NOT NULL
                       OR source='dexscreener_pumpswap')
                  AND destination_pool IS NOT NULL""",
                (snapshot_id, mint),
            ).fetchone()
            if row is not None:
                migration = dict(zip(
                    (
                        "observed_at", "source", "launchpad", "status",
                        "migration_signature", "destination_pool",
                        "evidence_json",
                    ),
                    row,
                ))
                migration["evidence"] = _parse_json(
                    migration.pop("evidence_json")
                )

    market_status = snapshot_data.get("market_data_status")
    groups = {
        group: _status_for_group(
            group, metrics, market_status
        )
        for group in METRIC_GROUPS
    }
    return {
        "mint": mint,
        "status": "available",
        "as_of": snapshot_data["ts"],
        "snapshot": {
            "id": snapshot_id,
            **identity,
            "dex_id": snapshot_data.get("dex_id"),
            "pair_address": snapshot_data.get("pair_address"),
            "target_token_mint": pairing["target_token_mint"],
            "base_token_mint": pairing["base_token_mint"],
            "base_token_symbol": pairing["base_token_symbol"],
            "quote_token_mint": pairing["quote_token_mint"],
            "quote_token_symbol": pairing["quote_token_symbol"],
            "quote_asset": pairing["quote_asset"],
            "target_token_side": pairing["target_token_side"],
            "pairing_status": pairing["pairing_status"],
            "pairing_context": pairing,
            "pair_created_at_ms": snapshot_data.get("pair_created_at_ms"),
            "price_usd": snapshot_data.get("price_usd"),
            "market_source": snapshot_data.get("market_source"),
            "market_source_ts": snapshot_data.get("market_source_ts"),
            "market_data_status": market_status,
        },
        "metrics": metrics,
        "pro_buyer_observation": pro_buyer_observation,
        "kol_wallet_observation": kol_observation,
        "bundler_observation": bundler_observation,
        "solana_tracker_fee_observation": (
            _solana_tracker_fee_observation(
                connection, mint, evidence_as_of
            )
        ),
        "pairing_context": pairing,
        "security_observation": security or None,
        "token_profile": _solana_tracker_token_profile(
            connection, mint, snapshot_data["ts"]
        ),
        "coverage": {
            "groups": groups,
            "market": {
                **market_coverage,
                "pairing_context": pairing,
                "metric_scope": pairing["metric_scope"],
            },
            "source_timestamps": {
                "snapshot": snapshot_data["ts"],
                "market": snapshot_data.get("market_source_ts")
                or snapshot_data["ts"],
                "security": security.get("observed_at"),
                "migration": migration.get("observed_at"),
            },
            "collection_status": collection_status,
            "migration_observation": migration or None,
            "security_observation_status": (
                "invalid_timestamp"
                if security_status in {"observed", "partial"}
                and security_freshness_status in {"invalid", "future"}
                else security_status
            ),
            "security_observation_semantic_status": (
                security.get("report_semantic_status", "unknown")
                if rugcheck_observation_present else "not_observed"
            ),
            "security_observation_freshness_status": security_freshness_status,
            "semantics": {
                "null_metric": (
                    "unavailable or not collected; never interpreted as zero"
                ),
                "security_observation": (
                    "latest observation attached to a found snapshot and received at or before analysis as-of"
                ),
            },
        },
    }
