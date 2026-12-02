import json
import logging
import math
import sqlite3
import threading
import time
import httpx
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, urlunsplit

from app.db import (
    DB_PATH,
    connect,
    run_write_transaction,
)
from app.providers.solana_tracker import (
    SolanaTrackerClient,
    SolanaTrackerError,
)
from app.callout_rechecks import enqueue_latest_callout_recheck
from app.migration_enrichment import record_stage_request
from app.migration_enrichment import stage_retry_at
from app.token_creation import is_solana_public_key
from app.token_filters import MIN_TOTAL_FEES_PAID_SOL


POOL_LIMIT = 55
MAX_CANDIDATE_TOKEN_INFO_ATTEMPTS_PER_MINT = 1
# A migration can arrive before Solana Tracker indexes its exact AMM pool.
# Retry that specific eventual-consistency response a few times; all other
# migration token-info requests retain the one-request budget.
MAX_MIGRATION_POOL_INDEX_ATTEMPTS_PER_MINT = 5
MAX_CANDIDATE_POOL_STATS_FAILURES = 1
MAX_MIGRATION_POOL_STATS_FAILURES = 1
# Do not spend Solana Tracker requests after a callout has been sent.
# Post-callout outcome coverage may remain incomplete as a result.
MAX_CALLOUT_WATCH_TOKEN_INFO_ATTEMPTS_PER_MINT = 0
TOKEN_INFO_REQUEST_LEASE_SECONDS = 120
# `solana_tracker_token_info_schedule.next_attempt_at` is NOT NULL. Use a
# terminal timestamp when a mint exhausts its request budget so the scheduler
# will not select it again, without violating the persisted schema.
TOKEN_INFO_TERMINAL_SCHEDULE_AT = "9999-12-31T23:59:59+00:00"
# Retained for the callout-watch scheduler; its request budget is zero.
CALLOUT_WATCH_INTERVAL_SECONDS = 60 * 60
# The provider client enforces a shared request interval across all Hunter
# processes. Keep token-info dispatch serial so migration-priority ordering is
# reflected in the requests sent to that shared throttle.
REQUEST_WORKERS = 1
DISCOVERY_INTERVAL_SECONDS = 30 * 60
DISCOVERY_FAILURE_RETRY_BASE_SECONDS = 30
DISCOVERY_FAILURE_RETRY_MAX_SECONDS = 5 * 60
# Poll the durable due queue at the API client's one-request-per-second
# throttle cadence. The client still enforces its configured RPM/RPS budget;
# the old two-second idle wait added latency when migration jobs were queued.
TOKEN_INFO_CHECK_INTERVAL_SECONDS = 1
KOL_HOLDER_PAGE_SIZE = 5000
POST_FEE_STATS_SETTLE_SECONDS = 4
RUGCHECK_UNAVAILABLE_RETRY_SECONDS = 60
MIGRATION_FEE_SEARCH_MAX_WAIT_SECONDS = 60
LOGGER = logging.getLogger(__name__)
DEXSCREENER_PAIR_URL = "https://api.dexscreener.com/latest/dex/pairs/solana/{}"
DEXSCREENER_TOKEN_PAIRS_URL = "https://api.dexscreener.com/token-pairs/v1/solana/{}"
def _dexscreener_pool_price_changes(mint, pool_address):
    """Fetch optional price changes from one exact-pool lookup."""
    empty = {"m5": None, "h1": None}
    if not isinstance(pool_address, str) or not pool_address:
        return empty, "pool_address_unavailable", 0
    url = DEXSCREENER_PAIR_URL.format(pool_address)
    try:
        response = httpx.get(
            url,
            timeout=httpx.Timeout(1.5, connect=0.75),
            follow_redirects=True,
        )
        response.raise_for_status()
        payload = response.json()
    except (httpx.HTTPError, ValueError) as error:
        return empty, type(error).__name__, 1
    pairs = payload.get("pairs") if isinstance(payload, dict) else None
    if not isinstance(pairs, list):
        pairs = []
    single_pair = payload.get("pair") if isinstance(payload, dict) else None
    if isinstance(single_pair, dict):
        pairs.append(single_pair)
    pair = next((
        item for item in pairs
        if isinstance(item, dict)
        and item.get("pairAddress") == pool_address
        and any(
            isinstance(item.get(side), dict)
            and item[side].get("address") == mint
            for side in ("baseToken", "quoteToken")
        )
    ), None)
    if pair is None:
        return empty, "exact_pool_unavailable_from_dexscreener", 1
    changes = pair.get("priceChange")
    changes = changes if isinstance(changes, dict) else {}
    result = {
        window: _finite_number(changes.get(window))
        for window in ("m5", "h1")
    }
    has_price_change = any(result.get(key) is not None for key in ("m5", "h1"))
    error = None if has_price_change else "exact_pool_price_change_unavailable"
    return result, error, 1


def _callout_watch_interval_seconds(watch_started_at, observed_at):
    return CALLOUT_WATCH_INTERVAL_SECONDS


def _utc_datetime(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _json(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _safe_attempt_count(value):
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError, OverflowError):
        return 0


def _profile_link(value):
    if not isinstance(value, str):
        return None
    value = value.strip()
    if not value or len(value) > 1000:
        return None
    try:
        parsed = urlsplit(value)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
        ):
            return None
    except ValueError:
        return None
    return urlunsplit(("https", parsed.netloc, parsed.path, "", ""))[:500]


def _token_profile_metadata(payload, mint):
    token = payload.get("token") if isinstance(payload, dict) else None
    if not isinstance(token, dict) or token.get("mint") != mint:
        return {
            "status": "identity_mismatch",
            "mint": mint,
            "social_links": [],
            "social_links_status": "unknown",
        }

    links = []
    strict_socials = token.get("strictSocials")
    if isinstance(strict_socials, dict):
        for platform, target in strict_socials.items():
            if not isinstance(platform, str):
                continue
            candidate = target
            if isinstance(target, dict):
                candidate = target.get("url") or target.get("link")
            url = _profile_link(candidate)
            if url is None:
                continue
            platform = platform.strip()[:40]
            if not platform:
                continue
            links.append({
                "platform": platform,
                "url": url,
            })
            if len(links) == 8:
                break

    profile = {
        "status": "available",
        "mint": mint,
        "name": (
            token.get("name", "").strip()[:120]
            if isinstance(token.get("name"), str) else None
        ),
        "symbol": (
            token.get("symbol", "").strip()[:40]
            if isinstance(token.get("symbol"), str) else None
        ),
        "description": (
            token.get("description", "").strip()[:1200]
            if isinstance(token.get("description"), str) else None
        ),
        "image_url": _profile_link(
            token.get("image") or token.get("imageUrl")
            or token.get("image_uri") or token.get("imageUri")
        ),
        "social_links": links,
        "social_links_status": "available" if links else "unavailable",
    }
    if not any(
        profile.get(field)
        for field in ("name", "symbol", "description", "social_links")
    ):
        profile["status"] = "empty"
    return profile


def _finite_number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        normalized = float(value)
        return normalized if math.isfinite(normalized) else None
    except (OverflowError, TypeError, ValueError):
        return None


def _token_activity_risk_summary(risk):
    """Retain compact activity-risk fields from the existing token response."""
    if not isinstance(risk, dict):
        return None

    def group(name):
        value = risk.get(name)
        if not isinstance(value, dict):
            return None
        count = value.get("count")
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            count = None
        balance = _finite_number(value.get("totalBalance"))
        percentage = _finite_number(value.get("totalPercentage"))
        return {
            "count": count,
            "total_balance": balance if balance is not None and balance >= 0 else None,
            "total_percentage": (
                percentage if percentage is not None and 0 <= percentage <= 100
                else None
            ),
        }

    dev = risk.get("dev")
    if isinstance(dev, dict):
        dev_percentage = _finite_number(
            dev.get("percentage", dev.get("totalPercentage"))
        )
        dev_amount = _finite_number(dev.get("amount", dev.get("balance")))
        dev_summary = {
            "percentage": (
                dev_percentage
                if dev_percentage is not None and 0 <= dev_percentage <= 100
                else None
            ),
            "amount": dev_amount if dev_amount is not None and dev_amount >= 0 else None,
        }
    else:
        dev_summary = None

    raw_risks = risk.get("risks")
    risks = None
    if isinstance(raw_risks, list):
        risks = []
        for item in raw_risks[:100]:
            if not isinstance(item, dict):
                continue
            name = item.get("name")
            level = item.get("level")
            description = item.get("description")
            if not isinstance(name, str) or not name.strip():
                continue
            risks.append({
                "name": name.strip()[:120],
                "level": level.strip().casefold()[:30]
                if isinstance(level, str) else "unknown",
                "description": description.strip()[:500]
                if isinstance(description, str) else "",
                "value": item.get("value") if isinstance(
                    item.get("value"), (str, int, float)
                ) else None,
            })

    score = _finite_number(risk.get("score"))
    score = score if score is not None and 0 <= score <= 10 else None
    missing_fields = []
    if score is None:
        missing_fields.append("score")
    if (
        not isinstance(dev_summary, dict)
        or dev_summary.get("percentage") is None
    ):
        missing_fields.append("dev.percentage")
    if risks is None:
        missing_fields.append("risks")
    return {
        "status": "observed" if not missing_fields else "incomplete",
        "score": score,
        "snipers": group("snipers"),
        "insiders": group("insiders"),
        "bundlers": group("bundlers"),
        "dev": dev_summary,
        "risks": risks,
        "missing_fields": missing_fields,
    }


def _h24_stats_values(stats):
    """Return validated H24 volume and buy/sell counts from ST stats."""
    if not isinstance(stats, dict):
        return {"volume": None, "buys": None, "sells": None}
    window = stats.get("24h") or stats.get("h24")
    if not isinstance(window, dict):
        window = {}
    volume_data = window.get("volume")
    volume = _finite_number(
        volume_data.get("total") if isinstance(volume_data, dict) else None
    )
    # The provider documents integer counts, but some edge responses serialize
    # count values as numeric strings/floats. Normalize finite whole numbers
    # instead of silently dropping otherwise usable pool stats.
    buys = _finite_number(window.get("buys"))
    sells = _finite_number(window.get("sells"))
    buys = int(buys) if buys is not None and buys.is_integer() and buys >= 0 else None
    sells = int(sells) if sells is not None and sells.is_integer() and sells >= 0 else None
    return {
        "volume": volume if volume is not None and volume >= 0 else None,
        "buys": buys if isinstance(buys, int) and not isinstance(buys, bool) and buys >= 0 else None,
        "sells": sells if isinstance(sells, int) and not isinstance(sells, bool) and sells >= 0 else None,
    }


def _chart_rolling_price_change(
    candles, current_price, observed_at_epoch, window_seconds,
    candle_seconds=300,
):
    """Return exact-pool rolling change from the window-start close to now.

    The lowest price in a window measures draw-up, not price change. Also,
    treating a pool's few seconds of history as both a 5m and 1h window
    invents rolling values. Require a candle close at or just before the
    actual window boundary and recent chart coverage. Callers separately gate
    provider percentages on the exact pool having existed for the full window.
    """
    current_price = _finite_number(current_price)
    if (
        current_price is None or current_price <= 0
        or not isinstance(candles, list)
    ):
        return None
    parsed = []
    for candle in candles:
        if not isinstance(candle, dict):
            continue
        timestamp = _finite_number(candle.get("time"))
        close = _finite_number(candle.get("close"))
        if timestamp is None or close is None or close <= 0:
            continue
        if timestamp >= 10_000_000_000:
            timestamp /= 1000.0
        if timestamp <= observed_at_epoch:
            parsed.append((timestamp, close))
    parsed.sort()
    if not parsed:
        return None

    start = observed_at_epoch - window_seconds
    if start >= observed_at_epoch:
        return None
    # Chart timestamps mark candle opens. Use the close of the last complete
    # candle at/before the requested boundary as the best available exact-pool
    # baseline. If that candle is too far from the boundary, the window is
    # unknown instead of being shortened to the pool's age.
    baseline_candidates = [
        (timestamp, close) for timestamp, close in parsed
        if timestamp + candle_seconds <= start
    ]
    if not baseline_candidates:
        return None
    baseline_time, baseline_price = baseline_candidates[-1]
    latest_time, _latest_close = parsed[-1]
    max_gap = candle_seconds * 2
    if start - (baseline_time + candle_seconds) > candle_seconds:
        return None
    if observed_at_epoch - (latest_time + candle_seconds) > max_gap:
        return None
    if any(
        later[0] - (earlier[0] + candle_seconds) > max_gap
        for earlier, later in zip(parsed, parsed[1:])
        if earlier[0] >= baseline_time
    ):
        return None
    return (current_price / baseline_price - 1.0) * 100.0


def _search_fee_result(payload, mint, *, minimum_fees_sol=MIN_TOTAL_FEES_PAID_SOL):
    data = payload.get("data") if isinstance(payload, dict) else None
    matches = [
        item for item in data
        if isinstance(item, dict) and item.get("mint") == mint
    ] if isinstance(data, list) else []
    if not matches:
        return "pending", None, "exact_mint_not_indexed"
    totals = []
    for item in matches:
        fees = item.get("fees")
        total = _finite_number(
            fees.get("total") if isinstance(fees, dict) else None
        )
        if total is None or total < 0:
            return "pending", None, "exact_mint_total_fees_missing_or_invalid"
        totals.append(total)
    if any(total < minimum_fees_sol for total in totals):
        return "rejected", min(totals), "total_fees_paid_below_minimum"
    return "passed", min(totals), "total_fees_paid_at_or_above_minimum"


def _migration_market_id(pool):
    """Map a PumpPortal migration protocol label to Solana Tracker's market."""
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


def _provider_market_matches(actual_market, expected_market):
    actual = str(actual_market or "").strip().casefold().replace("_", "-")
    if expected_market == "pumpswap":
        return actual in {"pumpswap", "pump-amm", "pumpfun-amm"}
    if expected_market in {"raydium", "meteora"}:
        return actual == expected_market or actual.startswith(expected_market + "-")
    return actual == expected_market


def _solana_tracker_pool(payload, mint, migration_pool=None):
    """Return the best exact-mint pool compatible with a migration label."""
    if not isinstance(payload, dict):
        return None
    token = payload.get("token")
    pools = payload.get("pools")
    if (
        not isinstance(token, dict)
        or token.get("mint") != mint
        or not isinstance(pools, list)
    ):
        return None
    expected_market = _migration_market_id(migration_pool)
    matching = [
        pool for pool in pools
        if isinstance(pool, dict)
        and pool.get("tokenAddress") == mint
        and is_solana_public_key(pool.get("poolId"))
        and (
            migration_pool is None
            or (
                pool.get("poolId") == migration_pool
                if is_solana_public_key(migration_pool)
                else expected_market is not None
                and _provider_market_matches(pool.get("market"), expected_market)
            )
        )
    ]
    # Some provider payloads omit market on a migration pool. Only accept a
    # unique exact-mint pool in that case; multiple candidates are ambiguous.
    if not matching and expected_market is not None:
        matching = [
            pool for pool in pools
            if isinstance(pool, dict)
            and pool.get("tokenAddress") == mint
            and is_solana_public_key(pool.get("poolId"))
            and not pool.get("market")
        ]
        if len(matching) != 1:
            matching = []
    # Pump AMM migrations can land on a provider pool market with a newly
    # indexed/renamed label (for example Meteora DLMM). If the migration-label
    # match is absent, use exactly one positive-liquidity exact-mint pool rather
    # than waiting forever for Solana Tracker to repeat the original label.
    if not matching and expected_market is not None:
        positive_liquidity = [
            pool for pool in pools
            if isinstance(pool, dict)
            and pool.get("tokenAddress") == mint
            and is_solana_public_key(pool.get("poolId"))
            and _finite_number(
                pool.get("liquidity", {}).get("usd")
                if isinstance(pool.get("liquidity"), dict) else None
            ) is not None
            and _finite_number(
                pool.get("liquidity", {}).get("usd")
                if isinstance(pool.get("liquidity"), dict) else None
            ) > 0
        ]
        if len(positive_liquidity) == 1:
            matching = positive_liquidity
    if not matching:
        return None
    pool = max(
        matching,
        key=lambda item: _finite_number(
            (item.get("liquidity") or {}).get("usd")
            if isinstance(item.get("liquidity"), dict) else None
        ) or 0,
    )
    return pool


def _migration_pool_stats_skip_reason(payload, mint, migration_pool):
    """Skip the second API call when token-info already fails a hard gate."""
    pool = _solana_tracker_pool(payload, mint, migration_pool)
    if pool is None:
        return None

    quote_mint = pool.get("quoteToken")
    price = _finite_number(
        pool.get("price", {}).get("usd")
        if isinstance(pool.get("price"), dict) else None
    )
    liquidity = _finite_number(
        pool.get("liquidity", {}).get("usd")
        if isinstance(pool.get("liquidity"), dict) else None
    )
    market_cap = _finite_number(
        pool.get("marketCap", {}).get("usd")
        if isinstance(pool.get("marketCap"), dict) else None
    )
    if not isinstance(quote_mint, str) or not quote_mint:
        return "exact migration pool has no quote mint"
    if price is None or price <= 0:
        return "token-info lacks the price required for a complete market snapshot"
    if liquidity is None or liquidity <= 0:
        return "token-info lacks the liquidity required for a complete market snapshot"
    if market_cap is None or market_cap <= 0:
        return "token-info lacks the market cap required for a complete market snapshot"

    from app.token_filters import get_profile

    profile = get_profile("post_bond")
    cap_bounds = profile["bounds"]["marketCap"]
    if cap_bounds["min"] is not None and market_cap < cap_bounds["min"]:
        return f"market cap {market_cap:g} is below the post-bond minimum"
    if cap_bounds["max"] is not None and market_cap > cap_bounds["max"]:
        return f"market cap {market_cap:g} is above the post-bond maximum"

    risk = payload.get("risk") if isinstance(payload, dict) else None
    fees = risk.get("fees") if isinstance(risk, dict) else None
    total_fees = _finite_number(
        fees.get("total") if isinstance(fees, dict) else None
    )
    fee_minimum = profile["bounds"]["fees"]["min"]
    if total_fees is None or (
        fee_minimum is not None and total_fees < fee_minimum
    ):
        return "token-info fee evidence is missing or below the post-bond minimum"

    token_profile = _token_profile_metadata(payload, mint)
    if profile.get("atLeastOneSocial") and not token_profile.get("social_links"):
        return "token-info has no social link required by the post-bond profile"

    # The frozen pool rule also has a liquidity floor. Read its current value
    # rather than duplicating the configured threshold in this worker.
    from app.callouts import _read_rule

    for condition in _read_rule().get("conditions", []):
        if condition.get("field") != "liquidity_usd":
            continue
        expected = condition.get("value")
        operator = condition.get("op")
        if (
            isinstance(expected, bool)
            or not isinstance(expected, (int, float))
            or not math.isfinite(expected)
        ):
            # An invalid rule is not evidence that this token fails it. Leave
            # the stats request available so normal eligibility validation
            # reports the configuration problem instead of skipping evidence.
            continue
        if (
            operator == ">=" and liquidity < expected
            or operator == ">" and liquidity <= expected
            or operator == "==" and liquidity != expected
            or operator == "<=" and liquidity > expected
            or operator == "<" and liquidity >= expected
        ):
            return "pool liquidity fails the frozen callout rule"
    return None


def _solana_tracker_market_pair(payload, mint, migration_pool, stats):
    """Normalize one verified Solana Tracker pool for Hunter's snapshot writer."""
    pool = _solana_tracker_pool(payload, mint, migration_pool)
    if pool is None:
        return None
    token = payload["token"]
    quote_mint = pool.get("quoteToken")
    if not isinstance(quote_mint, str) or not quote_mint:
        return None
    price = _finite_number(
        (pool.get("price") or {}).get("usd")
        if isinstance(pool.get("price"), dict) else None
    )
    supply = _finite_number(pool.get("tokenSupply"))
    # Use the provider's exact-mint supply and price. Preserve the provider's
    # raw response below for audit; FDV is Hunter's explicit calculation.
    fdv = price * supply if price is not None and supply is not None else None
    provider_events = payload.get("events")
    provider_events = provider_events if isinstance(provider_events, dict) else {}
    stats = stats if isinstance(stats, dict) else {}

    def stats_window(*names):
        for name in names:
            value = stats.get(name)
            if isinstance(value, dict):
                return value
        return {}

    volume = {}
    txns = {}
    for source_window, target_window in (
        (("5m", "m5"), "m5"),
        (("1h", "h1"), "h1"),
        (("4h", "h4"), "h4"),
        (("6h", "h6"), "h6"),
        (("24h", "h24"), "h24"),
    ):
        window = stats_window(*source_window)
        window_volume = window.get("volume")
        if isinstance(window_volume, dict):
            total_volume = _finite_number(window_volume.get("total"))
            if total_volume is not None:
                volume[target_window] = total_volume
        buys = window.get("buys")
        sells = window.get("sells")
        if (
            isinstance(buys, int) and not isinstance(buys, bool) and buys >= 0
            and isinstance(sells, int) and not isinstance(sells, bool) and sells >= 0
        ):
            txns[target_window] = {
                "buys": buys, "sells": sells, "total": buys + sells,
            }

    price_change = {}
    for source_window, target_window in (
        ("4h", "h4"), ("6h", "h6"), ("24h", "h24"),
    ):
        event = provider_events.get(source_window)
        if isinstance(event, dict):
            change = _finite_number(event.get("priceChangePercentage"))
            if change is not None:
                price_change[target_window] = change
        if target_window not in price_change:
            change = _finite_number(
                stats_window(source_window).get("priceChangePercentage")
            )
            if change is not None:
                price_change[target_window] = change

    created_at = pool.get("createdAt")
    if isinstance(created_at, str):
        try:
            parsed = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
            created_at = int(parsed.timestamp() * 1000)
        except (TypeError, ValueError, OverflowError):
            created_at = None
    if isinstance(created_at, (float, int)) and not isinstance(created_at, bool):
        # The Data API's pool `createdAt` is milliseconds; tolerate seconds in
        # older payloads without converting an already-millisecond value twice.
        created_at = int(created_at * 1000 if created_at < 10_000_000_000 else created_at)
    else:
        created_at = None

    return {
        "chainId": "solana",
        "pairAddress": pool["poolId"],
        "dexId": pool.get("market"),
        "baseToken": {
            "address": mint,
            "symbol": token.get("symbol") if isinstance(token.get("symbol"), str) else None,
        },
        "quoteToken": {
            "address": quote_mint,
            "symbol": (
                pool.get("quoteTokenSymbol")
                if isinstance(pool.get("quoteTokenSymbol"), str) else None
            ),
        },
        "priceUsd": price,
        "marketCap": (
            _finite_number(pool["marketCap"].get("usd"))
            if isinstance(pool.get("marketCap"), dict) else None
        ),
        "fdv": fdv,
        "liquidity": {
            "usd": (
                _finite_number(pool["liquidity"].get("usd"))
                if isinstance(pool.get("liquidity"), dict) else None
            ),
        },
        "volume": volume,
        "txns": txns,
        "priceChange": price_change,
        "pairCreatedAt": created_at,
        "info": {},
        "_provider": "solana_tracker",
        "_provider_stats": stats,
        "_provider_raw": payload,
    }


def _apply_authoritative_h24_stats(market_pair, stats):
    """Pin exact-pool H24 stats to the selected pool snapshot."""
    if not isinstance(market_pair, dict) or not isinstance(stats, dict):
        return market_pair
    values = _h24_stats_values(stats)
    volume = market_pair.setdefault("volume", {})
    txns = market_pair.setdefault("txns", {})
    if values["volume"] is not None:
        volume["h24"] = values["volume"]
    if values["buys"] is not None and values["sells"] is not None:
        txns["h24"] = {
            "buys": values["buys"],
            "sells": values["sells"],
            "total": values["buys"] + values["sells"],
        }
    market_pair["_provider_stats"] = stats
    return market_pair


def _token_authority_evidence(payload, mint):
    evidence = {
        "source": "solana_tracker_token_info",
        "source_kind": "provider_reported",
        "mint": mint,
        "status": "unknown",
        "fields": {
            name: {"status": "unknown", "address": None}
            for name in ("mint_authority", "freeze_authority")
        },
        "pool_ids": [],
        "reason": None,
    }
    token = payload.get("token")
    if not isinstance(token, dict) or token.get("mint") != mint:
        evidence["reason"] = "token_mint_missing_or_mismatched"
        return evidence
    pools = payload.get("pools")
    if not isinstance(pools, list):
        evidence["reason"] = "pools_missing_or_malformed"
        return evidence
    matching_pools = [
        pool for pool in pools
        if isinstance(pool, dict) and pool.get("tokenAddress") == mint
    ]
    if not matching_pools:
        evidence["reason"] = "no_pool_matches_exact_token_mint"
        return evidence

    names = {
        "mintAuthority": "mint_authority",
        "freezeAuthority": "freeze_authority",
    }
    for name, output_name in names.items():
        values = []
        for pool in matching_pools:
            security = pool.get("security")
            if not isinstance(security, dict) or name not in security:
                values.append(None)
                continue
            value = security[name]
            if value is None:
                values.append(("absent", None))
            elif is_solana_public_key(value):
                values.append(("present", value))
            else:
                values.append(None)
        normalized = set(value for value in values if value is not None)
        if len(normalized) == 1 and all(value is not None for value in values):
            status, address = normalized.pop()
            evidence["fields"][output_name] = {
                "status": status,
                "address": address,
            }
        elif len(normalized) > 1:
            evidence["fields"][output_name] = {
                "status": "unknown",
                "address": None,
                "reason": "conflicting_pool_authority_values",
            }
    evidence["pool_ids"] = [
        pool.get("poolId")
        for pool in matching_pools
        if isinstance(pool.get("poolId"), str)
    ]
    if all(
        evidence["fields"][field]["status"] in {"present", "absent"}
        for field in names.values()
    ):
        evidence["status"] = "valid"
    else:
        evidence["reason"] = "authority_field_missing_or_malformed"
    return evidence


class SolanaTrackerCollectionWorker:
    """Collect latest-token discovery and bounded token-fee observations."""

    def __init__(
        self,
        api_client=None,
        *,
        db_path=DB_PATH,
        stop_event=None,
        pool_limit=POOL_LIMIT,
        request_workers=REQUEST_WORKERS,
        discovery_interval_seconds=DISCOVERY_INTERVAL_SECONDS,
    ):
        for name, value in (
            ("pool_limit", pool_limit),
            ("request_workers", request_workers),
            ("discovery_interval_seconds", discovery_interval_seconds),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer.")
        if pool_limit > POOL_LIMIT:
            raise ValueError(f"pool_limit cannot exceed {POOL_LIMIT}.")
        self.api_client = api_client or SolanaTrackerClient()
        self._owns_api_client = api_client is None
        self.db_path = db_path
        self.stop_event = stop_event or threading.Event()
        self.pool_limit = pool_limit
        self.request_workers = request_workers
        self.discovery_interval_seconds = discovery_interval_seconds
        self._thread = None

    def _connect_db(self):
        connection = connect(self.db_path)
        connection.row_factory = sqlite3.Row
        return connection

    def _schedule_discovery_retry(self, now, *, retry_after_seconds=None):
        connection = self._connect_db()
        retry_at = None
        consecutive_failures = None
        try:
            def persist_retry():
                nonlocal retry_at, consecutive_failures
                row = connection.execute(
                    "SELECT consecutive_failures "
                    "FROM solana_tracker_discovery_state WHERE id=1"
                ).fetchone()
                prior_failures = int(row[0] or 0) if row is not None else 0
                if retry_after_seconds is not None:
                    delay = max(1.0, float(retry_after_seconds))
                    consecutive_failures = prior_failures
                else:
                    consecutive_failures = prior_failures + 1
                    delay = min(
                        DISCOVERY_FAILURE_RETRY_BASE_SECONDS
                        * (2 ** min(consecutive_failures - 1, 10)),
                        DISCOVERY_FAILURE_RETRY_MAX_SECONDS,
                    )
                retry_at = now + timedelta(seconds=delay)
                connection.execute(
                    """UPDATE solana_tracker_discovery_state
                    SET next_attempt_at=?,consecutive_failures=? WHERE id=1""",
                    (retry_at.isoformat(), consecutive_failures),
                )

            run_write_transaction(
                connection, "defer_failed_discovery", persist_retry,
                component="solana_tracker_collection",
                max_attempts=5, base_delay=0.1,
            )
        finally:
            connection.close()
        return retry_at, consecutive_failures

    def discover_if_due(self, *, now=None):
        """Keep Solana Tracker latest-token discovery disabled."""
        return {
            "status": "disabled",
            "requests": 0,
            "records_returned": 0,
            "candidates_added": 0,
            "candidates_seen": 0,
            "malformed_records": 0,
        }

    def _eligible_tokens(self, connection, now):
        # The worker may be passed a plain sqlite3 connection by tests or
        # maintenance code. These query results are consumed by column name.
        connection.row_factory = sqlite3.Row
        # Only one canonical durable migration job per mint may trigger
        # Solana Tracker HTTP requests, regardless of which RPC reported it.
        enrichment_ready = connection.execute(
            """SELECT 1 FROM sqlite_master
            WHERE type='table' AND name='migration_enrichment_jobs'"""
        ).fetchone() is not None
        if enrichment_ready:
            self._expire_migration_fee_search_waits(connection, now)
            self._reactivate_creator_history_rugcheck_rejections(
                connection, now
            )
            self._reactivate_holder_coverage_blocked_migrations(
                connection, now
            )
            self._reactivate_market_index_waiting_migrations(connection, now)
            self._reconcile_exhausted_rugcheck_migrations(connection, now)
            self._reconcile_exhausted_market_index_migrations(connection, now)
        event_rows = connection.execute(
            """SELECT j.event_id,j.mint,j.pool,j.search_status,
                      j.search_attempt_count,j.search_fee_total,
                      j.search_data_received_at,j.search_last_error,j.updated_at,
                      j.holder_attempt_count,
                      j.fee_status,j.dex_status,
                      j.fee_attempt_count,j.dex_attempt_count,j.dex_last_error,
                      j.dex_pair_available_at,
                      j.event_received_at AS migration_event_at,
                      (SELECT s.id FROM snapshots s WHERE s.mint=j.mint
                       ORDER BY datetime(s.ts) DESC,s.id DESC LIMIT 1) AS snapshot_id,
                      (SELECT s.market_cap_usd FROM snapshots s WHERE s.mint=j.mint
                       ORDER BY datetime(s.ts) DESC,s.id DESC LIMIT 1) AS market_cap_usd
               FROM migration_enrichment_jobs j
               JOIN pumpportal_migration_event_inbox pp
                 ON pp.event_id=j.event_id
                AND pp.mint=j.mint
                AND pp.pool=j.pool
                AND datetime(pp.received_at)=datetime(j.event_received_at)
                AND pp.processing_status NOT LIKE 'rejected%'
                AND pp.processing_status<>'failed_market_data_unavailable'
                AND pp.processing_status<>'coalesced_duplicate'
                AND json_valid(pp.event_json)
                AND json_extract(pp.event_json,'$.txType')='migrate'
                AND json_extract(pp.event_json,'$.mint')=j.mint
                AND json_extract(pp.event_json,'$.pool')=j.pool
                AND pp.signature IS NOT NULL
                AND NOT EXISTS (
                    SELECT 1
                    FROM pumpportal_migration_event_inbox earlier
                    WHERE earlier.mint=pp.mint
                      AND earlier.event_id<>pp.event_id
                      AND earlier.signature IS NOT NULL
                      AND earlier.processing_status<>'coalesced_duplicate'
                      AND json_valid(earlier.event_json)
                      AND json_extract(earlier.event_json,'$.txType')='migrate'
                      AND (
                          datetime(earlier.received_at)
                              < datetime(pp.received_at)
                          OR (
                              datetime(earlier.received_at)
                                  = datetime(pp.received_at)
                              AND earlier.event_id<pp.event_id
                          )
                      )
                )
               WHERE (
                   (j.search_status='pending'
                    AND j.search_attempt_count=0
                    AND j.holder_status='complete'
                    AND (j.search_next_attempt_at IS NULL
                         OR datetime(j.search_next_attempt_at)<=datetime(?)))
                   OR (j.search_status='complete' AND (
                       (j.fee_status='pending'
                        AND (j.fee_next_attempt_at IS NULL
                             OR datetime(j.fee_next_attempt_at)<=datetime(?)))
                       OR (j.dex_status='pending'
                           AND (j.dex_next_attempt_at IS NULL
                                OR datetime(j.dex_next_attempt_at)<=datetime(?)))
                   ))
               )
               ORDER BY
                   CASE
                     WHEN j.search_status='pending'
                          AND j.search_attempt_count=0 THEN 0
                     WHEN j.search_status='pending' THEN 1
                     ELSE 2
                   END,
                   CASE
                     WHEN j.search_status='pending'
                          AND j.search_last_error IS NULL THEN 0
                     WHEN j.search_status='pending' THEN 1
                     ELSE 2
                   END,
                   CASE WHEN j.search_status='pending'
                              AND j.search_attempt_count=0
                        THEN datetime(j.event_received_at) END ASC,
                   CASE WHEN j.search_status='complete'
                        THEN datetime(j.event_received_at) END DESC,
                   CASE WHEN j.search_status='pending'
                             AND j.search_last_error IS NOT NULL
                        THEN datetime(j.updated_at) END,
                   datetime(j.event_received_at),j.event_id
               LIMIT ?""",
            (
                now.isoformat(), now.isoformat(), now.isoformat(),
                self.pool_limit,
            ),
        ).fetchall() if enrichment_ready else []
        event_tokens = []
        for row in event_rows:
            item = dict(row)
            item["migration_pending"] = int(
                item.get("search_status") == "complete"
                and (
                    item.get("fee_status") == "pending"
                    or item.get("dex_status") == "pending"
                )
            )
            item["search_pending"] = int(item.get("search_status") == "pending")
            event_tokens.append(item)

        # No snapshot recovery, candidate polling, or callout outcome sampling
        # can add a token to this request list.
        return event_tokens

    @staticmethod
    def _expire_migration_fee_search_waits(connection, now):
        """Stop retrying migrations whose exact-mint fee data never indexed.

        The search fee check remains mandatory for callout eligibility. A
        provider indexing delay must not leave a migration eligible for a
        callout many minutes after the event, so unresolved searches expire
        one minute after their first request and become terminal failures.
        """
        now_text = now.isoformat()
        cutoff = (
            now - timedelta(seconds=MIGRATION_FEE_SEARCH_MAX_WAIT_SECONDS)
        ).isoformat()

        def expire():
            rows = connection.execute(
                """SELECT event_id,mint FROM migration_enrichment_jobs
                WHERE search_status='pending'
                  AND search_first_request_at IS NOT NULL
                  AND datetime(search_first_request_at)<=datetime(?)""",
                (cutoff,),
            ).fetchall()
            if not rows:
                return 0
            event_ids = [row["event_id"] for row in rows]
            connection.executemany(
                """UPDATE migration_enrichment_jobs
                SET search_status='failed',search_next_attempt_at=NULL,
                    search_last_error=?,
                    fee_status=CASE WHEN fee_status='pending'
                        THEN 'failed' ELSE fee_status END,
                    fee_next_attempt_at=CASE WHEN fee_status='pending'
                        THEN NULL ELSE fee_next_attempt_at END,
                    fee_last_error=CASE WHEN fee_status='pending'
                        THEN ? ELSE fee_last_error END,
                    dex_status=CASE WHEN dex_status='pending'
                        THEN 'failed' ELSE dex_status END,
                    dex_next_attempt_at=CASE WHEN dex_status='pending'
                        THEN NULL ELSE dex_next_attempt_at END,
                    dex_last_error=CASE WHEN dex_status='pending'
                        THEN ? ELSE dex_last_error END,
                    updated_at=?
                WHERE event_id=? AND search_status='pending'""",
                [
                    (
                        "Solana Tracker exact-mint fee data unavailable "
                        f"after {MIGRATION_FEE_SEARCH_MAX_WAIT_SECONDS}-second "
                        "migration search window",
                        "Solana Tracker exact-mint fee data unavailable "
                        f"after {MIGRATION_FEE_SEARCH_MAX_WAIT_SECONDS}-second "
                        "migration search window",
                        "Solana Tracker exact-mint fee data unavailable "
                        f"after {MIGRATION_FEE_SEARCH_MAX_WAIT_SECONDS}-second "
                        "migration search window",
                        now_text,
                        event_id,
                    )
                    for event_id in event_ids
                ],
            )
            connection.executemany(
                """UPDATE pumpportal_migration_event_inbox
                SET processing_status='failed_fee_data_unavailable',
                    processed_at=?,processing_error=?,next_discovery_at=NULL,
                    last_discovery_error=NULL
                WHERE event_id=?
                  AND processing_status IN ('pending','associated')""",
                [
                    (
                        now_text,
                        "Solana Tracker exact-mint fee data unavailable "
                        f"after {MIGRATION_FEE_SEARCH_MAX_WAIT_SECONDS}-second "
                        "migration search window",
                        event_id,
                    )
                    for event_id in event_ids
                ],
            )
            return len(event_ids)

        expired, _ = run_write_transaction(
            connection,
            "expire_migration_fee_search_waits",
            expire,
            component="solana_tracker_collection",
        )
        if expired:
            LOGGER.warning(
                "Expired migration fee searches after bounded indexing wait "
                "count=%s max_wait_seconds=%s",
                expired,
                MIGRATION_FEE_SEARCH_MAX_WAIT_SECONDS,
            )
        return expired


    @staticmethod
    def _reactivate_creator_history_rugcheck_rejections(connection, now):
        now_text = now.isoformat()

        def reactivate():
            rows = connection.execute(
                """SELECT event.event_id,event.mint,event.received_at,
                          job.search_status
                FROM pumpportal_migration_event_inbox event
                JOIN migration_enrichment_jobs job
                  ON job.event_id=event.event_id
                WHERE event.processing_status='rejected_rugcheck'
                  AND event.processing_error LIKE
                      '%rugcheck_reports_danger_level_risks%'"""
            ).fetchall()
            reactivated = 0
            for event_id, mint, received_at, search_status in rows:
                check_row = connection.execute(
                    """SELECT risks_json,creator
                    FROM token_checks
                    WHERE mint=? ORDER BY checked_at DESC,id DESC LIMIT 1""",
                    (mint,),
                ).fetchone()
                if check_row is None:
                    continue
                try:
                    risks_json = (
                        check_row["risks_json"]
                        if hasattr(check_row, "keys")
                        else check_row[0]
                    )
                    risks = json.loads(risks_json or "[]")
                except json.JSONDecodeError:
                    continue
                creator = str(
                    check_row["creator"]
                    if hasattr(check_row, "keys")
                    else check_row[1]
                    or ""
                ).strip()
                try:
                    from app.callouts import RESPECTED_RUGCHECK_CREATOR_EXCEPTIONS
                    creator_exception = (
                        creator in RESPECTED_RUGCHECK_CREATOR_EXCEPTIONS
                    )
                except (ImportError, AttributeError):
                    creator_exception = False
                if not creator_exception:
                    continue
                danger_names = [
                    str(item.get("name") or "").strip().casefold()
                    for item in risks
                    if isinstance(item, dict)
                    and str(item.get("level") or "").strip().casefold()
                    == "danger"
                ]
                if not danger_names or any(
                    "creator history" not in name
                    or "rugged" not in name
                    for name in danger_names
                ):
                    continue
                connection.execute(
                    """UPDATE migration_enrichment_jobs
                    SET search_status='pending',
                        search_next_attempt_at=NULL,
                        search_last_error=NULL,
                        holder_status='pending',
                        holder_next_attempt_at=?,
                        holder_last_error='fresh_rugcheck_required_for_creator_exception',
                        fee_status='pending',
                        fee_next_attempt_at=NULL,
                        fee_last_error=NULL,
                        dex_status='pending',
                        dex_next_attempt_at=NULL,
                        dex_last_error=NULL,
                        updated_at=?
                    WHERE event_id=?""",
                    (now_text, now_text, event_id),
                )
                connection.execute(
                    """UPDATE pumpportal_migration_event_inbox
                    SET processing_status='pending',processed_at=NULL,
                        processing_error='waiting_for_market_snapshot',
                        next_discovery_at=?,
                        last_discovery_error=NULL
                    WHERE event_id=? AND processing_status='rejected_rugcheck'""",
                    (now_text, event_id),
                )
                reactivated += 1
            return reactivated

        reactivated, _ = run_write_transaction(
            connection,
            "reactivate_creator_history_rugcheck_rejections",
            reactivate,
            component="solana_tracker_collection",
        )
        if reactivated:
            LOGGER.info(
                "Reactivated %d migration(s) rejected only for creator-history "
                "RugCheck danger",
                reactivated,
            )
        return reactivated


    @staticmethod
    def _reactivate_holder_coverage_blocked_migrations(connection, now):
        failure_reason = (
            "RugCheck did not pass; no retry scheduled: "
            "holder_concentration_coverage_incomplete"
        )
        now_text = now.isoformat()
        has_blocked_migration = connection.execute(
            """SELECT 1 FROM migration_enrichment_jobs
            WHERE search_status='failed'
              AND holder_status='complete'
              AND search_last_error=?
            LIMIT 1""",
            (failure_reason,),
        ).fetchone()
        if has_blocked_migration is None:
            return 0

        def reactivate():
            cursor = connection.execute(
                """UPDATE migration_enrichment_jobs
                SET search_status='pending',search_next_attempt_at=?,
                    search_last_error=NULL,
                    fee_status=CASE
                        WHEN fee_status='skipped_rugcheck_unavailable'
                        THEN 'pending' ELSE fee_status END,
                    fee_next_attempt_at=CASE
                        WHEN fee_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE fee_next_attempt_at END,
                    fee_last_error=CASE
                        WHEN fee_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE fee_last_error END,
                    dex_status=CASE
                        WHEN dex_status='skipped_rugcheck_unavailable'
                        THEN 'pending' ELSE dex_status END,
                    dex_next_attempt_at=CASE
                        WHEN dex_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE dex_next_attempt_at END,
                    dex_last_error=CASE
                        WHEN dex_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE dex_last_error END,
                    updated_at=?
                WHERE search_status='failed'
                  AND holder_status='complete'
                  AND search_last_error=?""",
                (now_text, now_text, failure_reason),
            )
            reactivated_count = cursor.rowcount
            if reactivated_count:
                connection.execute(
                    """UPDATE pumpportal_migration_event_inbox
                    SET processing_status='pending',processed_at=NULL,
                        processing_error=NULL,next_discovery_at=?,
                        last_discovery_error=NULL
                    WHERE processing_status='failed_rugcheck_unavailable'
                      AND processing_error=?
                      AND event_id IN (
                          SELECT event_id FROM migration_enrichment_jobs
                          WHERE search_status='pending'
                            AND search_last_error IS NULL
                            AND updated_at=?
                      )""",
                    (now_text, failure_reason, now_text),
                )
            return reactivated_count

        reactivated_count = run_write_transaction(
            connection,
            "reactivate_holder_coverage_blocked_migrations",
            reactivate,
            component="solana_tracker_collection",
        )
        if reactivated_count:
            LOGGER.info(
                "Reactivated migration jobs blocked only by incomplete "
                "holder concentration coverage count=%s",
                reactivated_count,
            )
        return reactivated_count

    @staticmethod
    def _reactivate_market_index_waiting_migrations(connection, now):
        """Reopen RugCheck-blocked jobs after a valid later report arrives."""
        now_text = now.isoformat()

        def reactivate():
            cursor = connection.execute(
                """UPDATE migration_enrichment_jobs
                SET search_status='pending',search_next_attempt_at=?,
                    search_last_error=NULL,
                    fee_status=CASE WHEN fee_status='skipped_rugcheck_unavailable'
                        THEN 'pending' ELSE fee_status END,
                    fee_next_attempt_at=CASE
                        WHEN fee_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE fee_next_attempt_at END,
                    fee_last_error=CASE
                        WHEN fee_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE fee_last_error END,
                    dex_status=CASE WHEN dex_status='skipped_rugcheck_unavailable'
                        THEN 'pending' ELSE dex_status END,
                    dex_next_attempt_at=CASE
                        WHEN dex_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE dex_next_attempt_at END,
                    dex_last_error=CASE
                        WHEN dex_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE dex_last_error END,
                    updated_at=?
                WHERE search_status='failed'
                  AND search_last_error=
                    'RugCheck report unavailable or incomplete; no retry scheduled.'
                  AND holder_status='complete'
                  AND EXISTS (
                      SELECT 1 FROM security_observations security
                      WHERE security.mint=migration_enrichment_jobs.mint
                        AND security.http_status=200
                        AND security.report_parse_status='valid'
                        AND security.report_semantic_status IN ('valid','partial')
                        AND security.report_freshness_status NOT IN ('invalid','future')
                        AND security.total_holders IS NOT NULL
                        AND security.top_holders_json IS NOT NULL
                  )""",
                (now_text, now_text),
            )
            recovered = cursor.rowcount
            if recovered:
                connection.execute(
                    """UPDATE pumpportal_migration_event_inbox
                    SET processing_status=CASE WHEN matched_snapshot_id IS NULL
                            THEN 'pending' ELSE 'associated' END,
                        processed_at=NULL,processing_error='waiting_for_market_snapshot',
                        next_discovery_at=?,last_discovery_error=NULL
                    WHERE event_id IN (
                        SELECT event_id FROM migration_enrichment_jobs
                        WHERE search_status='pending' AND updated_at=?
                    )""",
                    (now_text, now_text),
                )
            # Keep already-recovered jobs from old versions consistent too.
            cursor = connection.execute(
                """UPDATE pumpportal_migration_event_inbox
                SET processing_status='pending',processed_at=NULL,
                    processing_error='waiting_for_market_snapshot',
                    next_discovery_at=?,last_discovery_error=NULL
                WHERE processing_status='failed_rugcheck_unavailable'
                  AND processing_error='RugCheck report unavailable or incomplete; no retry scheduled.'
                  AND event_id IN (
                      SELECT event_id FROM migration_enrichment_jobs
                      WHERE search_status='failed'
                        AND fee_status='skipped_rugcheck_unavailable'
                        AND dex_status='skipped_rugcheck_unavailable'
                        AND holder_status='complete'
                        AND search_last_error=
                          'RugCheck report unavailable or incomplete; no retry scheduled.'
                        AND search_status='pending'
                  )""",
                (now_text,),
            )
            return recovered + cursor.rowcount

        count, _ = run_write_transaction(
            connection,
            "reactivate_market_index_waiting_migrations",
            reactivate,
            component="solana_tracker_collection",
        )
        if count:
            LOGGER.info(
                "Reactivated migration jobs waiting on a market pool after "
                "RugCheck refresh count=%s", count,
            )
        return count

    @staticmethod
    def _reconcile_exhausted_rugcheck_migrations(connection, now):
        """Resume under-limit legacy jobs and close exhausted RugCheck jobs."""
        now_text = now.isoformat()

        def reconcile():
            cursor = connection.execute(
                """UPDATE migration_enrichment_jobs
                SET search_status='pending',search_next_attempt_at=?,
                    search_last_error=NULL,
                    holder_status='pending',holder_next_attempt_at=?,
                    holder_last_error=NULL,
                    fee_status=CASE WHEN fee_status='skipped_rugcheck_unavailable'
                        THEN 'pending' ELSE fee_status END,
                    fee_next_attempt_at=CASE
                        WHEN fee_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE fee_next_attempt_at END,
                    fee_last_error=CASE
                        WHEN fee_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE fee_last_error END,
                    dex_status=CASE WHEN dex_status='skipped_rugcheck_unavailable'
                        THEN 'pending' ELSE dex_status END,
                    dex_next_attempt_at=CASE
                        WHEN dex_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE dex_next_attempt_at END,
                    dex_last_error=CASE
                        WHEN dex_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE dex_last_error END,
                    updated_at=?
                WHERE search_status='failed'
                  AND search_last_error LIKE
                    'RugCheck report unavailable or incomplete%'
                  AND holder_status IN ('failed','pending')
                  AND holder_attempt_count<5""",
                (now_text, now_text, now_text),
            )
            reactivated = cursor.rowcount
            if reactivated:
                connection.execute(
                    """UPDATE pumpportal_migration_event_inbox
                    SET processing_status=CASE WHEN matched_snapshot_id IS NULL
                            THEN 'pending' ELSE 'associated' END,
                        processed_at=NULL,
                        processing_error='waiting_for_rugcheck_report',
                        next_discovery_at=?,last_discovery_error=NULL
                    WHERE processing_status='failed_rugcheck_unavailable'
                      AND event_id IN (
                          SELECT event_id FROM migration_enrichment_jobs
                          WHERE search_status='pending' AND updated_at=?
                      )""",
                    (now_text, now_text),
                )
            closed = connection.execute(
                """UPDATE pumpportal_migration_event_inbox
                SET processing_status='failed_rugcheck_unavailable',
                    processed_at=COALESCE(processed_at,?),
                    processing_error=COALESCE(
                        (SELECT j.search_last_error
                         FROM migration_enrichment_jobs j
                         WHERE j.event_id=pumpportal_migration_event_inbox.event_id),
                        'RugCheck report unavailable after five requests.'
                    ),
                    next_discovery_at=NULL,last_discovery_error=NULL
                WHERE processing_status IN ('pending','associated')
                  AND event_id IN (
                      SELECT event_id FROM migration_enrichment_jobs
                      WHERE holder_status='failed'
                        AND holder_attempt_count>=5
                        AND holder_last_error LIKE
                          'RugCheck report unavailable or incomplete%'
                  )""",
                (now_text,),
            ).rowcount
            return reactivated, closed

        counts, _ = run_write_transaction(
            connection,
            "reconcile_exhausted_rugcheck_migrations",
            reconcile,
            component="solana_tracker_collection",
        )
        reactivated, closed = counts
        if reactivated or closed:
            LOGGER.info(
                "Reconciled migrations after RugCheck report attempts "
                "reactivated=%s scrapped=%s", reactivated, closed,
            )
        return reactivated + closed

    @staticmethod
    def _reconcile_exhausted_market_index_migrations(connection, now):
        """Keep the enrichment job terminal when its inbox is terminal."""
        now_text = now.isoformat()

        def reconcile():
            cursor = connection.execute(
                """UPDATE migration_enrichment_jobs
                SET dex_status='failed',dex_next_attempt_at=NULL,
                    dex_last_error=COALESCE(dex_last_error,?),updated_at=?
                WHERE dex_status='pending'
                  AND event_id IN (
                      SELECT event_id FROM pumpportal_migration_event_inbox
                      WHERE processing_status='failed_market_data_unavailable'
                  )""",
                (
                    "Solana Tracker did not index the exact migration pool "
                    "after the bounded lookup budget.",
                    now_text,
                ),
            )
            return cursor.rowcount

        count, _ = run_write_transaction(
            connection,
            "reconcile_exhausted_market_index_migrations",
            reconcile,
            component="solana_tracker_collection",
        )
        if count:
            LOGGER.info(
                "Reconciled terminal exact-pool migration rows count=%s", count
            )
        return count

    @staticmethod
    def _reactivate_stale_rugcheck_blocked_migrations(connection, now):
        """Retry historical jobs closed while their RugCheck evidence was stale."""
        now_text = now.isoformat()
        reasons = (
            "RugCheck did not pass; no retry scheduled: "
            "rugcheck_observation_invalid_or_stale",
            "RugCheck did not pass; no retry scheduled: "
            "no_exact_mint_rugcheck_observation_as_of_decision",
        )

        def reactivate():
            cursor = connection.execute(
                """UPDATE migration_enrichment_jobs
                SET search_status='pending',search_next_attempt_at=?,
                    search_last_error=NULL,
                    fee_status=CASE
                        WHEN fee_status='skipped_rugcheck_unavailable'
                        THEN 'pending' ELSE fee_status END,
                    fee_next_attempt_at=CASE
                        WHEN fee_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE fee_next_attempt_at END,
                    fee_last_error=CASE
                        WHEN fee_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE fee_last_error END,
                    dex_status=CASE
                        WHEN dex_status='skipped_rugcheck_unavailable'
                        THEN 'pending' ELSE dex_status END,
                    dex_next_attempt_at=CASE
                        WHEN dex_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE dex_next_attempt_at END,
                    dex_last_error=CASE
                        WHEN dex_status='skipped_rugcheck_unavailable'
                        THEN NULL ELSE dex_last_error END,
                    updated_at=?
                WHERE search_status='failed' AND holder_status='complete'
                  AND search_last_error IN (?,?)""",
                (now_text, now_text, *reasons),
            )
            count = cursor.rowcount
            if count:
                connection.execute(
                    """UPDATE pumpportal_migration_event_inbox
                    SET processing_status=CASE WHEN matched_snapshot_id IS NULL
                            THEN 'pending' ELSE 'associated' END,
                        processed_at=NULL,processing_error=NULL,
                        next_discovery_at=?,last_discovery_error=NULL
                    WHERE processing_status='failed_rugcheck_unavailable'
                      AND processing_error IN (?,?)
                      AND event_id IN (
                          SELECT event_id FROM migration_enrichment_jobs
                          WHERE search_status='pending' AND updated_at=?
                      )""",
                    (now_text, *reasons, now_text),
                )
            return count

        count, _retry_count = run_write_transaction(
            connection,
            "reactivate_stale_rugcheck_blocked_migrations",
            reactivate,
            component="solana_tracker_collection",
        )
        if count:
            LOGGER.info(
                "Reactivated migration jobs blocked by stale or missing "
                "RugCheck evidence count=%s", count,
            )
        return count



    @staticmethod
    def _migration_rug_snapshot(connection, token, as_of):
        snapshot = {"mint": token["mint"], "ts": as_of.isoformat()}
        event_id = token.get("event_id")
        if not isinstance(event_id, str):
            return snapshot
        row = connection.execute(
            """SELECT snapshot.pair_address
            FROM pumpportal_migration_event_inbox event
            JOIN snapshots snapshot
              ON snapshot.id=event.matched_snapshot_id
             AND snapshot.mint=event.mint
            WHERE event.event_id=? AND event.mint=?
              AND event.processing_status='associated'
              AND snapshot.found=1""",
            (event_id, token["mint"]),
        ).fetchone()
        if row is not None and isinstance(row["pair_address"], str):
            snapshot["pair_address"] = row["pair_address"]
        return snapshot

    def _request_migration_search(self, tokens, now):
        token = next(
            (item for item in tokens if item.get("search_pending")), None
        )
        if token is None:
            return 0

        connection = self._connect_db()
        try:
            from app.callouts import _rug_risk_gate

            rugcheck = _rug_risk_gate(
                connection, self._migration_rug_snapshot(
                    connection, token, now
                ),
            )
            rug_status = rugcheck.get("status")
            if rug_status == "FAIL":
                reasons = rugcheck.get("reasons") or [
                    "rugcheck_hard_rejection"
                ]
                reason_text = ",".join(str(reason) for reason in reasons)[:500]
                updated_at = datetime.now(timezone.utc).isoformat()

                def reject_rug_token():
                    connection.execute(
                        """UPDATE migration_enrichment_jobs
                        SET search_status='rejected',
                            search_last_error=?,search_next_attempt_at=NULL,
                            fee_status=CASE WHEN fee_status='pending'
                                THEN 'skipped_rugcheck_rejected' ELSE fee_status END,
                            fee_next_attempt_at=NULL,
                            dex_status=CASE WHEN dex_status='pending'
                                THEN 'skipped_rugcheck_rejected' ELSE dex_status END,
                            dex_next_attempt_at=NULL,updated_at=?
                        WHERE event_id=? AND search_status='pending'""",
                        (
                            f"RugCheck rejected migration: {reason_text}",
                            updated_at, token["event_id"],
                        ),
                    )
                    connection.execute(
                        """UPDATE pumpportal_migration_event_inbox
                        SET processing_status='rejected_rugcheck',
                            processed_at=?,processing_error=?,
                            next_discovery_at=NULL,last_discovery_error=NULL
                        WHERE event_id=?
                          AND processing_status IN ('pending','associated')""",
                        (
                            updated_at,
                            f"RugCheck rejected migration: {reason_text}",
                            token["event_id"],
                        ),
                    )

                run_write_transaction(
                    connection,
                    "reject_migration_after_rugcheck",
                    reject_rug_token,
                    component="solana_tracker_collection",
                )
                LOGGER.info(
                    "Solana Tracker search skipped after RugCheck rejection "
                    "mint=%s event_id=%s reasons=%s",
                    token["mint"], token["event_id"], reason_text,
                )
                return 0
            if rug_status != "PASS":
                reason = rugcheck.get(
                    "reason", "rugcheck_not_passed"
                )
                updated_at = datetime.now(timezone.utc).isoformat()
                retry_at = (
                    datetime.now(timezone.utc)
                    + timedelta(seconds=RUGCHECK_UNAVAILABLE_RETRY_SECONDS)
                ).isoformat()

                def defer_for_unavailable_rugcheck():
                    connection.execute(
                        """UPDATE migration_enrichment_jobs
                        SET search_status='pending',search_next_attempt_at=?,
                            search_last_error=?,
                            updated_at=?
                        WHERE event_id=? AND search_status='pending'""",
                        (
                            retry_at,
                            f"RugCheck evidence unavailable; retry scheduled: {reason}"[:500],
                            updated_at,
                            token["event_id"],
                        ),
                    )

                run_write_transaction(
                    connection,
                    "defer_migration_for_rugcheck_unavailable",
                    defer_for_unavailable_rugcheck,
                    component="solana_tracker_collection",
                )
                LOGGER.info(
                    "Solana Tracker search deferred until RugCheck evidence "
                    "is available mint=%s event_id=%s retry_at=%s reason=%s",
                    token["mint"], token["event_id"], retry_at, reason,
                )
                return 0
                LOGGER.info(
                    "Solana Tracker /search deferred until fresh RugCheck "
                    "evidence is available mint=%s event_id=%s retry_at=%s "
                    "reason=%s",
                    token["mint"], token["event_id"],
                    retry_at, reason,
                )
                return 0
            # Reserve the mint's single fee lookup before the provider call.
            # If the process crashes or result persistence fails, this durable
            # reservation prevents spending another request for the same mint.
            request_started_at = datetime.now(timezone.utc)

            def reserve_fee_lookup():
                return connection.execute(
                    """UPDATE migration_enrichment_jobs
                    SET search_attempt_count=search_attempt_count+1,
                        search_first_request_at=COALESCE(
                            search_first_request_at,?),
                        search_next_attempt_at=NULL,updated_at=?
                    WHERE event_id=? AND search_status='pending'
                      AND search_attempt_count=0""",
                    (request_started_at.isoformat(), request_started_at.isoformat(),
                     token["event_id"]),
                ).rowcount

            reserved, _ = run_write_transaction(
                connection, "reserve_migration_fee_lookup",
                reserve_fee_lookup, component="solana_tracker_collection",
            )
            if not reserved:
                return 0
        finally:
            connection.close()

        try:
            search_result = self.api_client.search_tokens(
                token["mint"], limit=100,
            )
            status, total, reason = _search_fee_result(
                search_result, token["mint"]
            )
        except SolanaTrackerError as error:
            status = (
                "rejected" if error.key_failover_exhausted else "pending"
            )
            total = None
            failure_kind = (
                "credit_exhausted" if error.key_quota_exhausted
                else "key_rejected"
                if error.http_status in {401, 403}
                else "request_failed"
            )
            reason = f"solana_tracker_key_failover_{failure_kind}:{error}"
        except Exception as error:
            # A reserved search must always get a durable outcome. Previously
            # an unexpected client/API programming error escaped here and
            # left search_status='pending' until the unrelated 60-second
            # expiry worker mislabeled it as provider data unavailable.
            status = "pending"
            total = None
            reason = (
                "solana_tracker_search_internal_error:"
                f"{type(error).__name__}: {str(error)[:300]}"
            )
            LOGGER.exception(
                "Solana Tracker migration fee search failed internally "
                "mint=%s event_id=%s",
                token["mint"], token["event_id"],
            )
        received_at = datetime.now(timezone.utc)
        connection = self._connect_db()
        try:
            def persist_search_result():
                row = connection.execute(
                    """SELECT search_attempt_count FROM
                    migration_enrichment_jobs WHERE event_id=?""",
                    (token["event_id"],),
                ).fetchone()
                if row is None:
                    return
                connection.execute(
                    """UPDATE migration_enrichment_jobs
                    SET search_status=?,
                        search_first_request_at=COALESCE(search_first_request_at,?),
                        search_data_received_at=CASE WHEN ? IN
                            ('passed','rejected') THEN ? ELSE
                            search_data_received_at END,
                        search_next_attempt_at=NULL,search_fee_total=?,
                        search_last_error=?,updated_at=?
                    WHERE event_id=? AND search_status='pending'""",
                    (
                        "complete" if status == "passed" else status,
                        request_started_at.isoformat(),
                        status, received_at.isoformat(),
                        total,
                        None if status == "passed" else reason,
                        received_at.isoformat(), token["event_id"],
                    ),
                )
                if status == "pending":
                    # One fee lookup is the entire per-mint budget. Missing or
                    # temporarily unavailable data is terminal; never repeat
                    # a paid request for this mint.
                    connection.execute(
                        """UPDATE migration_enrichment_jobs
                        SET search_status='failed',search_next_attempt_at=NULL,
                            fee_status=CASE WHEN fee_status='pending'
                                THEN 'failed' ELSE fee_status END,
                            fee_next_attempt_at=NULL,
                            dex_status=CASE WHEN dex_status='pending'
                                THEN 'failed' ELSE dex_status END,
                            dex_next_attempt_at=NULL,
                            search_last_error=?,updated_at=?
                        WHERE event_id=?""",
                        (reason, received_at.isoformat(), token["event_id"]),
                    )
                    connection.execute(
                        """UPDATE pumpportal_migration_event_inbox
                        SET processing_status='failed_fee_data_unavailable',
                            processed_at=?,processing_error=?,
                            next_discovery_at=NULL,last_discovery_error=NULL
                        WHERE event_id=?
                          AND processing_status IN ('pending','associated')""",
                        (received_at.isoformat(), str(reason)[:500],
                         token["event_id"]),
                    )
                if status == "rejected":
                    key_failover_rejected = reason.startswith(
                        "solana_tracker_key_failover_"
                    )
                    rejected_event_status = (
                        "rejected_provider_quota_exhausted"
                        if reason.startswith(
                            "solana_tracker_key_failover_credit_exhausted:"
                        )
                        else "rejected_provider_keys_exhausted"
                        if key_failover_rejected
                        else "rejected_eligibility"
                    )
                    skipped_stage_status = (
                        "scrapped_provider_key_failover_exhausted"
                        if key_failover_rejected
                        else "skipped_fee_minimum"
                    )
                    connection.execute(
                        """UPDATE migration_enrichment_jobs
                        SET fee_status=CASE WHEN fee_status='pending'
                                THEN ? ELSE fee_status END,
                            fee_next_attempt_at=NULL,
                            dex_status=CASE WHEN dex_status='pending'
                                THEN ? ELSE dex_status END,
                            dex_next_attempt_at=NULL
                        WHERE event_id=?""",
                        (skipped_stage_status, skipped_stage_status,
                         token["event_id"]),
                    )
                    connection.execute(
                        """UPDATE pumpportal_migration_event_inbox
                        SET processing_status=?,
                            processed_at=?,processing_error=?,
                            next_discovery_at=NULL,last_discovery_error=NULL
                        WHERE event_id=?
                          AND processing_status IN ('pending','associated')""",
                        (
                            rejected_event_status,
                            received_at.isoformat(),
                            (
                                "Migration scrapped after Solana Tracker key "
                                "failover exhaustion: "
                                if key_failover_rejected else
                                "Migration fee eligibility rejected: "
                            ) + reason[:400],
                            token["event_id"],
                        ),
                    )

            run_write_transaction(
                connection,
                "persist_migration_search_result",
                persist_search_result,
                component="solana_tracker_collection",
            )
        finally:
            connection.close()
        LOGGER.info(
            "Migration total-fees search result mint=%s event_id=%s "
            "status=%s total_fees_sol=%s reason=%s",
            token["mint"], token["event_id"], status, total, reason,
        )
        return 1


    def _request_token_info(self, tokens, now):
        tokens = [
            dict(token) if hasattr(token, "keys") else token
            for token in tokens
        ]
        # Multiple migration events can point at the same mint. One provider
        # response is sufficient for that token, so only the first due event
        # in queue order may initiate /tokens and /stats requests this pass.
        unique_tokens = []
        seen_mints = set()
        for token in tokens:
            mint = token.get("mint")
            if not isinstance(mint, str) or mint in seen_mints:
                continue
            seen_mints.add(mint)
            unique_tokens.append(token)
        tokens = unique_tokens
        # Enforce the API boundary here as well: no candidate, recovered
        # snapshot, or post-callout token may trigger a Solana Tracker request.
        tokens = [
            token for token in tokens
            if token.get("event_id") and token.get("migration_pending")
        ]
        # Check candidates in queue order until a request is actually
        # reservable. Truncating here lets one stale/unsupported RugCheck
        # result permanently starve every later migration in the due queue.
        connection = self._connect_db()
        try:
            due = []
            rugcheck_deferred = []
            now_text = now.isoformat()
            lease_until = (
                now + timedelta(seconds=TOKEN_INFO_REQUEST_LEASE_SECONDS)
            ).isoformat()

            def reserve_token_info_requests():
                due.clear()
                for token in tokens:
                    mint = token["mint"]
                    if token.get("migration_pending"):
                        # Require a passing, current RugCheck gate before
                        # spending any Solana Tracker request. Unsupported
                        # evidence waits for the RugCheck worker to refresh it.
                        from app.callouts import _rug_risk_gate

                        rugcheck = _rug_risk_gate(
                            connection,
                            self._migration_rug_snapshot(
                                connection, token, now
                            ),
                        )
                        rug_status = rugcheck.get("status")
                        if rug_status != "PASS":
                            if rug_status != "FAIL":
                                rug_reason = rugcheck.get(
                                    "reason", "rugcheck_not_passed"
                                )
                                rugcheck_deferred.append((
                                    mint, rug_reason,
                                ))
                                if rug_reason in {
                                    "rugcheck_observation_invalid_or_stale",
                                    "no_exact_mint_rugcheck_observation_as_of_decision",
                                    "holder_concentration_coverage_incomplete",
                                }:
                                    # Put a stale RugCheck report back at the
                                    # head of its provider queue. Otherwise a
                                    # completed-but-stale observation can hold
                                    # this migration behind unrelated backlog.
                                    connection.execute(
                                        """UPDATE migration_enrichment_jobs
                                        SET holder_status='pending',
                                            holder_next_attempt_at=?,
                                            holder_last_error=?,updated_at=?
                                        WHERE event_id=? AND mint=?
                                          AND holder_status='complete'""",
                                        (
                                            now.isoformat(),
                                            "fresh_rugcheck_required_for_migration_market_data",
                                            now.isoformat(), token.get("event_id"), mint,
                                        ),
                                    )
                                continue
                            reasons = rugcheck.get("reasons") or [
                                "rugcheck_hard_rejection"
                            ]
                            reason_text = ",".join(
                                str(reason) for reason in reasons
                            )[:500]
                            connection.execute(
                                """UPDATE migration_enrichment_jobs
                                SET fee_status=CASE WHEN fee_status='pending'
                                      THEN 'skipped_rugcheck_rejected'
                                      ELSE fee_status END,
                                    fee_next_attempt_at=CASE WHEN fee_status='pending'
                                      THEN NULL ELSE fee_next_attempt_at END,
                                    fee_last_error=CASE WHEN fee_status='pending'
                                      THEN ? ELSE fee_last_error END,
                                    dex_status=CASE WHEN dex_status='pending'
                                      THEN 'skipped_rugcheck_rejected'
                                      ELSE dex_status END,
                                    dex_next_attempt_at=CASE WHEN dex_status='pending'
                                      THEN NULL ELSE dex_next_attempt_at END,
                                    dex_last_error=CASE WHEN dex_status='pending'
                                      THEN ? ELSE dex_last_error END,
                                    updated_at=? WHERE event_id=?""",
                                (
                                    f"Skipped after RugCheck hard rejection: {reason_text}",
                                    f"Skipped after RugCheck hard rejection: {reason_text}",
                                    now_text,
                                    token.get("event_id"),
                                ),
                            )
                            LOGGER.info(
                                "Solana Tracker migration requests skipped "
                                "after fresh RugCheck hard rejection "
                                "mint=%s event_id=%s reasons=%s",
                                mint, token.get("event_id"), reason_text,
                            )
                            continue
                    attempt_since = (
                        token.get("watch_started_at")
                        if token.get("callout_watch")
                        else token.get("migration_event_at")
                    )
                    schedule = connection.execute(
                        """SELECT last_attempt_at,next_attempt_at
                        FROM solana_tracker_token_info_schedule WHERE mint=?""",
                        (mint,),
                    ).fetchone()
                    # The schedule is also the cross-process request lease.
                    # Check it before attempt counters so a second worker
                    # cannot mark an in-flight request exhausted or duplicate it.
                    if (
                        not token.get("callout_watch")
                        and schedule is not None
                        and _utc_datetime(schedule[1]) > now
                    ):
                        continue
                    prior_attempts = connection.execute(
                        """SELECT COUNT(*) FROM solana_tracker_token_info_observations
                        WHERE mint=?
                          AND (? IS NULL OR datetime(observed_at)>=datetime(?))""",
                        (
                            mint,
                            attempt_since,
                            attempt_since,
                        ),
                    ).fetchone()[0]
                    if token.get("migration_pending"):
                        event_budget = connection.execute(
                            """SELECT fee_attempt_count,dex_attempt_count
                            FROM migration_enrichment_jobs WHERE event_id=?""",
                            (token["event_id"],),
                        ).fetchone()
                        if event_budget is not None:
                            # One /tokens/{mint} response serves both fee and
                            # market enrichment. Count the request against the
                            # event budget too, so an older migration or
                            # duplicated event cannot evade the per-mint cap.
                            prior_attempts = max(
                                int(prior_attempts),
                                int(event_budget[0] or 0),
                                int(event_budget[1] or 0),
                            )
                    waiting_for_index = (
                        token.get("migration_pending")
                        and "not indexed an exact-mint pool"
                        in str(token.get("dex_last_error") or "")
                    )
                    attempt_limit = (
                        MAX_MIGRATION_POOL_INDEX_ATTEMPTS_PER_MINT
                        if waiting_for_index
                        else 1 if token.get("migration_pending")
                        else MAX_CALLOUT_WATCH_TOKEN_INFO_ATTEMPTS_PER_MINT
                        if token.get("callout_watch")
                        else MAX_CANDIDATE_TOKEN_INFO_ATTEMPTS_PER_MINT
                    )
                    if (
                        attempt_limit is not None
                        and prior_attempts >= attempt_limit
                    ):
                        if token.get("migration_pending"):
                            exhausted_error = (
                                "Solana Tracker migration token-info request "
                                f"budget exhausted after {attempt_limit} "
                                "requests; unavailable fields remain unknown."
                            )
                            connection.execute(
                                """UPDATE migration_enrichment_jobs
                                SET fee_status=CASE WHEN fee_status='pending'
                                      THEN 'failed' ELSE fee_status END,
                                    fee_next_attempt_at=CASE WHEN fee_status='pending'
                                      THEN NULL ELSE fee_next_attempt_at END,
                                    fee_last_error=CASE WHEN fee_status='pending'
                                      THEN ? ELSE fee_last_error END,
                                    dex_status=CASE WHEN dex_status='pending'
                                      THEN 'failed' ELSE dex_status END,
                                    dex_next_attempt_at=CASE WHEN dex_status='pending'
                                      THEN NULL ELSE dex_next_attempt_at END,
                                    dex_last_error=CASE WHEN dex_status='pending'
                                      THEN ? ELSE dex_last_error END,
                                    updated_at=? WHERE event_id=?""",
                                (exhausted_error, exhausted_error, now_text,
                                 token["event_id"]),
                            )
                        elif token.get("callout_watch"):
                            connection.execute(
                                """UPDATE callout_observation_watch_state
                                SET coverage_status='attempt_limit_reached',
                                    coverage_reason=?,next_attempt_at=NULL,
                                    last_error=?,updated_at=? WHERE mint=?""",
                                (
                                    f"Callout observation request budget exhausted after {attempt_limit} requests.",
                                    "callout_watch_request_budget_exhausted",
                                    now_text,
                                    mint,
                                ),
                            )
                        else:
                            # Do not keep re-fetching the same payload
                            # after the request budget is spent. The schedule
                            # column is NOT NULL, so park it at the terminal
                            # timestamp instead of clearing it with NULL.
                            connection.execute(
                                """UPDATE solana_tracker_token_info_schedule
                                SET next_attempt_at=?,updated_at=? WHERE mint=?""",
                                (TOKEN_INFO_TERMINAL_SCHEDULE_AT, now_text, mint),
                            )
                        continue
                    due.append(token)
                    connection.execute(
                        """INSERT INTO solana_tracker_token_info_schedule
                        (mint,last_attempt_at,next_attempt_at,updated_at)
                        VALUES (?,?,?,?)
                        ON CONFLICT(mint) DO UPDATE SET
                            last_attempt_at=excluded.last_attempt_at,
                            next_attempt_at=excluded.next_attempt_at,
                            updated_at=excluded.updated_at""",
                        (mint, now_text, lease_until, now_text),
                    )
                    if token.get("callout_watch"):
                        connection.execute(
                            """UPDATE callout_observation_watch_state
                            SET last_requested_at=?,next_attempt_at=?,
                                updated_at=? WHERE mint=?""",
                            (now_text, lease_until, now_text, mint),
                        )
                    # Keep the established one-request-per-tick budget while
                    # allowing deferred or rejected items to be skipped.
                    break

            run_write_transaction(
                connection, "reserve_token_info_requests",
                reserve_token_info_requests,
                component="solana_tracker_collection",
            )
        finally:
            connection.close()

        if rugcheck_deferred:
            current_log_time = time.monotonic()
            last_log_time = getattr(
                self, "_rugcheck_deferred_log_at", 0.0
            )
            if current_log_time - last_log_time >= 30.0:
                self._rugcheck_deferred_log_at = current_log_time
                samples = ",".join(
                    f"{mint}:{reason}"
                    for mint, reason in rugcheck_deferred[:3]
                )
                LOGGER.info(
                    "Skipped deferred migrations while selecting a stats "
                    "request candidates=%s selected=%s samples=%s",
                    len(rugcheck_deferred), due[0]["mint"] if due else "none",
                    samples,
                )

        # Dispatch in priority order. SolanaTrackerClient has a cross-process
        # throttle and per-request round-robin key selection; serial dispatch
        # prevents workers from reserving slots out of order and sending later
        # ordinary work ahead of a newly observed migration.
        results = []
        for token in due:
            request_started_at = datetime.now(timezone.utc).isoformat()
            market_stats_error = None
            stats_attempts = 0
            if token.get("event_id"):
                connection = self._connect_db()
                try:
                    if token.get("fee_status") == "pending":
                        record_stage_request(
                            connection, token["mint"], "fee", request_started_at,
                            event_id=token["event_id"],
                        )
                    # /tokens/{mint} is one shared request for fee and pool
                    # discovery. Start only stages that are still pending; a
                    # stats retry must not reset an already completed fee gate.
                    if token.get("dex_status") == "pending":
                        record_stage_request(
                            connection, token["mint"], "dex", request_started_at,
                            event_id=token["event_id"],
                        )
                    if (
                        token.get("fee_status") == "pending"
                        or token.get("dex_status") == "pending"
                    ):
                        if int(token.get("fee_attempt_count") or 0) == 0 and token.get(
                            "fee_status"
                        ) == "pending":
                            LOGGER.info(
                                "Migration fee request started provider=solana_tracker "
                                "mint=%s event_id=%s",
                                token["mint"], token["event_id"],
                            )
                        if int(token.get("dex_attempt_count") or 0) == 0 and token.get(
                            "dex_status"
                        ) == "pending":
                            LOGGER.info(
                                "Migration market request started provider=solana_tracker "
                                "mint=%s event_id=%s protocol_label=%s",
                                token["mint"], token["event_id"], token.get("pool"),
                            )
                finally:
                    connection.close()
            try:
                payload = self.api_client.get_token_info(token["mint"])
                market_stats = None
                market_stats_error = None
                market_stats_status = "not_requested"
                stats_attempts = 0
                if (
                    isinstance(payload, dict)
                ):
                    # PumpPortal supplies a migration protocol label (e.g.
                    # "pump-amm"), while Solana Tracker requires the actual
                    # pool account address for /stats/{mint}/{pool}.
                    token_identity = payload.get("token")
                    matching_pool = (
                        _solana_tracker_pool(payload, token["mint"], token.get("pool"))
                        if isinstance(token_identity, dict)
                        and token_identity.get("mint") == token["mint"]
                        else None
                    )
                    if matching_pool is not None and token.get("event_id"):
                        stats_connection = self._connect_db()
                        try:
                            stats_attempts = stats_connection.execute(
                                """SELECT COUNT(*) FROM
                                solana_tracker_token_info_observations
                                WHERE mint=? AND market_stats_status='failed'
                                  AND market_stats_error NOT LIKE
                                    'Solana Tracker token response did not contain%'
                                  AND market_stats_error NOT LIKE
                                    'Solana Tracker has not returned the exact migration pool%'
                                  AND datetime(observed_at)>=datetime(?)""",
                                (token["mint"], token.get("migration_event_at")),
                            ).fetchone()[0]
                            previous_stats_row = stats_connection.execute(
                                """SELECT market_stats_json FROM
                                solana_tracker_token_info_observations
                                WHERE mint=? AND market_stats_status IN
                                  ('success','reused')
                                  AND datetime(observed_at)>=datetime(?)
                                  AND datetime(observed_at)>=datetime(?,'-30 seconds')
                                ORDER BY datetime(observed_at) DESC,id DESC
                                LIMIT 1""",
                                (token["mint"], token.get("migration_event_at"),
                                 request_started_at),
                            ).fetchone()
                            try:
                                previous_stats = (
                                    json.loads(previous_stats_row[0])
                                    if previous_stats_row is not None
                                    and previous_stats_row[0] else None
                                )
                            except (TypeError, ValueError, json.JSONDecodeError):
                                previous_stats = None
                        finally:
                            stats_connection.close()
                        if isinstance(previous_stats, dict):
                            market_stats = previous_stats
                            market_stats_status = "reused"
                        elif (
                            token.get("event_id")
                            or stats_attempts < MAX_MIGRATION_POOL_STATS_FAILURES
                        ):
                            skip_reason = _migration_pool_stats_skip_reason(
                                payload, token["mint"], token.get("pool")
                            )
                            if skip_reason is not None:
                                market_stats_status = "skipped_preeligibility"
                                market_stats_error = SolanaTrackerError(
                                    "Skipped Solana Tracker pool stats because "
                                    f"token-info already fails a required gate: {skip_reason}."
                                )
                                LOGGER.info(
                                    "Solana Tracker pool-stats request skipped "
                                    "after token-info precheck mint=%s event_id=%s "
                                    "reason=%s",
                                    token["mint"], token.get("event_id"), skip_reason,
                                )
                            else:
                                try:
                                    stats_attempts += 1
                                    market_stats = self.api_client.get_pool_stats(
                                        token["mint"], matching_pool["poolId"]
                                    )
                                    h24_stats = (
                                        market_stats.get("24h")
                                        or market_stats.get("h24")
                                    )
                                    recognized_stats = (
                                        isinstance(h24_stats, dict)
                                        and isinstance(h24_stats.get("buys"), int)
                                        and not isinstance(h24_stats.get("buys"), bool)
                                        and h24_stats.get("buys") >= 0
                                        and isinstance(h24_stats.get("sells"), int)
                                        and not isinstance(h24_stats.get("sells"), bool)
                                        and h24_stats.get("sells") >= 0
                                    )
                                    market_stats_status = (
                                        "success" if recognized_stats else "failed"
                                    )
                                    if not recognized_stats:
                                        market_stats_error = SolanaTrackerError(
                                            "Solana Tracker pool-stats response lacked "
                                            "required 24h buy/sell counts."
                                        )
                                except SolanaTrackerError as stats_error:
                                    market_stats_error = stats_error
                                    market_stats_status = "failed"
                        else:
                            market_stats_status = "failed"
                            market_stats_error = SolanaTrackerError(
                                "Solana Tracker pool-stats request budget exhausted."
                            )
                    elif (
                        matching_pool is None
                        and (token.get("event_id") or token.get("migration_event_at"))
                    ):
                        market_stats_status = "pending_index"
                        market_stats_error = SolanaTrackerError(
                            "Solana Tracker has not indexed an exact-mint pool for the migration market yet."
                        )
                results.append((
                    token, payload, None,
                    request_started_at,
                    datetime.now(timezone.utc).isoformat(),
                    market_stats, market_stats_status, market_stats_error,
                    stats_attempts,
                ))
            except SolanaTrackerError as error:
                results.append((
                    token, None, error,
                    request_started_at,
                    datetime.now(timezone.utc).isoformat(),
                    None, "not_requested", None, 0,
                ))

        connection = self._connect_db()
        failures = 0
        try:
            def persist_token_info_results():
                nonlocal failures
                failures = 0
                for (token, payload, error, request_started_at, observed_at,
                     market_stats, market_stats_status,
                     market_stats_error, stats_attempts) in results:
                    observed_time = _utc_datetime(observed_at)
                    dex_prior_attempts = _safe_attempt_count(
                        token.get("dex_attempt_count")
                    )
                    dex_attempt_number = dex_prior_attempts + 1
                    fees = None
                    total = None
                    quota_deferred = bool(
                        error is not None
                        and (
                            getattr(error, "quota_exhausted", False)
                            or (
                                getattr(error, "provider_blocked", False)
                                and error.http_status is None
                            )
                        )
                    )
                    key_failover_exhausted = bool(
                        error is not None
                        and getattr(error, "key_failover_exhausted", False)
                    )
                    status = (
                        "deferred" if quota_deferred
                        else "failed" if error else "invalid_response"
                    )
                    error_text = str(error) if error else None
                    if key_failover_exhausted and token.get("event_id"):
                        terminal_status = (
                            "scrapped_provider_quota_exhausted"
                            if getattr(error, "key_quota_exhausted", False)
                            else "scrapped_provider_keys_exhausted"
                        )
                        connection.execute(
                            """UPDATE migration_enrichment_jobs
                            SET search_status='rejected',
                                search_next_attempt_at=NULL,
                                search_last_error=?,
                                fee_status=CASE WHEN fee_status='pending'
                                  THEN ? ELSE fee_status END,
                                fee_next_attempt_at=NULL,fee_last_error=?,
                                dex_status=CASE WHEN dex_status='pending'
                                  THEN ? ELSE dex_status END,
                                dex_next_attempt_at=NULL,dex_last_error=?,
                                updated_at=? WHERE event_id=?""",
                            (
                                error_text[:500], terminal_status,
                                error_text[:500], terminal_status,
                                error_text[:500], observed_at,
                                token["event_id"],
                            ),
                        )
                        connection.execute(
                            """UPDATE pumpportal_migration_event_inbox
                            SET processing_status=?,processed_at=?,
                                processing_error=?,next_discovery_at=NULL,
                                last_discovery_error=NULL
                            WHERE event_id=?""",
                            (
                                "rejected_provider_quota_exhausted"
                                if getattr(error, "key_quota_exhausted", False)
                                else "rejected_provider_keys_exhausted",
                                observed_at,
                                "Migration scrapped after Solana Tracker "
                                "key failover exhaustion: "
                                + error_text[:400],
                                token["event_id"],
                            ),
                        )
                        connection.execute(
                            """UPDATE solana_tracker_token_info_schedule
                            SET next_attempt_at=?,updated_at=? WHERE mint=?""",
                            (
                                TOKEN_INFO_TERMINAL_SCHEDULE_AT,
                                observed_at, token["mint"],
                            ),
                        )
                        failures += 1
                        LOGGER.error(
                            "Migration scrapped after Solana Tracker key "
                            "failover exhaustion mint=%s event_id=%s "
                            "reason=%s",
                            token["mint"], token["event_id"],
                            terminal_status,
                        )
                        continue
                    if quota_deferred:
                        # Local budget blocks are deferred without storing an
                        # empty observation or consuming provider attempts.
                        retry_delay = max(
                            1.0, float(error.retry_after_seconds or 3600)
                        )
                        retry_at = (
                            observed_time + timedelta(seconds=retry_delay)
                        ).isoformat()
                        connection.execute(
                            """UPDATE solana_tracker_token_info_schedule
                            SET next_attempt_at=?,updated_at=? WHERE mint=?""",
                            (retry_at, observed_at, token["mint"]),
                        )
                        if token.get("callout_watch"):
                            connection.execute(
                                """UPDATE callout_observation_watch_state
                                SET next_attempt_at=?,last_error=?,updated_at=?
                                WHERE mint=?""",
                                (
                                    retry_at,
                                    "solana_tracker_request_deferred_by_quota",
                                    observed_at,
                                    token["mint"],
                                ),
                            )
                        if token.get("event_id"):
                            connection.execute(
                                """UPDATE migration_enrichment_jobs
                                SET fee_attempt_count=MAX(0,fee_attempt_count-
                                      CASE WHEN fee_status='pending' THEN 1 ELSE 0 END),
                                    dex_attempt_count=MAX(0,dex_attempt_count-
                                      CASE WHEN dex_status='pending' THEN 1 ELSE 0 END),
                                    fee_next_attempt_at=CASE
                                      WHEN fee_status='pending' THEN ?
                                      ELSE fee_next_attempt_at END,
                                    dex_next_attempt_at=CASE
                                      WHEN dex_status='pending' THEN ?
                                      ELSE dex_next_attempt_at END,
                                    fee_last_error=CASE
                                      WHEN fee_status='pending' THEN ?
                                      ELSE fee_last_error END,
                                    dex_last_error=CASE
                                      WHEN dex_status='pending' THEN ?
                                      ELSE dex_last_error END,
                                    updated_at=? WHERE event_id=?""",
                                (
                                    retry_at, retry_at, error_text, error_text,
                                    observed_at, token["event_id"],
                                ),
                            )
                        LOGGER.info(
                            "Solana Tracker request deferred by quota or key "
                            "availability without consuming "
                            "provider attempts "
                            "mint=%s retry_at=%s.",
                            token["mint"], retry_at,
                        )
                        continue
                    authority_evidence = {
                        "source": "solana_tracker_token_info",
                        "source_kind": "provider_reported",
                        "mint": token["mint"],
                        "status": "unknown",
                        "fields": {
                            name: {"status": "unknown", "address": None}
                            for name in ("mint_authority", "freeze_authority")
                        },
                        "pool_ids": [],
                        "reason": (
                            "token_info_request_failed" if error
                            else "token_info_response_invalid"
                        ),
                    }
                    bundler_status = "unknown"
                    bundler_count = None
                    bundler_total_balance = None
                    bundler_total_percentage = None
                    bundlers = None
                    risk_activity = None
                    token_profile = {
                        "status": "unavailable",
                        "mint": token["mint"],
                        "social_links": [],
                        "social_links_status": "unknown",
                    }
                    if isinstance(payload, dict):
                        token_profile = _token_profile_metadata(
                            payload, token["mint"]
                        )
                        authority_evidence = _token_authority_evidence(
                            payload, token["mint"]
                        )
                        token_identity = payload.get("token")
                        if (
                            not isinstance(token_identity, dict)
                            or token_identity.get("mint") != token["mint"]
                        ):
                            error_text = (
                                "Solana Tracker token-info token mint was "
                                "missing or did not match the requested mint."
                            )
                        else:
                            risk = payload.get("risk")
                            fees = risk.get("fees") if isinstance(risk, dict) else None
                            risk_activity = _token_activity_risk_summary(risk)
                            raw_bundlers = risk.get("bundlers") if isinstance(risk, dict) else None
                            if isinstance(raw_bundlers, dict):
                                bundlers = raw_bundlers
                                count = raw_bundlers.get("count")
                                balance = _finite_number(raw_bundlers.get("totalBalance"))
                                percentage = _finite_number(raw_bundlers.get("totalPercentage"))
                                if (isinstance(count, int) and not isinstance(count, bool)
                                        and 0 <= count <= 9_223_372_036_854_775_807
                                        and count >= 0 and balance is not None and balance >= 0
                                        and percentage is not None and 0 <= percentage <= 100):
                                    bundler_status = "observed"
                                    bundler_count = count
                                    bundler_total_balance = balance
                                    bundler_total_percentage = percentage
                                else:
                                    bundler_status = "invalid"
                            elif isinstance(risk, dict):
                                bundler_status = "missing"
                        if (
                            isinstance(token_identity, dict)
                            and token_identity.get("mint") == token["mint"]
                            and isinstance(fees, dict)
                        ):
                            total = _finite_number(fees.get("total"))
                            if total is not None and total >= 0:
                                status = "success"
                            else:
                                error_text = (
                                    "Solana Tracker token-info risk.fees.total "
                                    "was missing, malformed, or negative."
                                )
                        elif isinstance(token_identity, dict) and token_identity.get("mint") == token["mint"]:
                            error_text = (
                                "Solana Tracker token-info risk.fees.total "
                                "was missing, malformed, or negative."
                            )
                    failures += status != "success"
                    market_pair = _solana_tracker_market_pair(
                        payload, token["mint"], token.get("pool"), market_stats
                    )
                    market_pair = _apply_authoritative_h24_stats(
                        market_pair, market_stats
                    )
                    missing_dex_price_windows = []
                    if market_pair is not None:
                        price_changes = market_pair.setdefault("priceChange", {})
                        provider_changes = {
                            window: _finite_number(price_changes.get(window))
                            for window in ("m5", "h1")
                        }
                        # Price changes are optional for callout dispatch. Do
                        # not make a synchronous DexScreener request here;
                        # queue bounded exact-pool enrichment after snapshot
                        # persistence so provider latency cannot delay the
                        # migration callout.
                        dex_changes = {"m5": None, "h1": None}
                        dex_error = None
                        dex_attempts = 0
                        for window in ("m5", "h1"):
                            if provider_changes[window] is not None:
                                price_changes[window] = provider_changes[window]
                            # The active eligibility rule accepts only
                            # DexScreener exact-pool observations. Even if
                            # Solana Tracker supplied a display value, fetch
                            # DexScreener independently for a later edit.
                            missing_dex_price_windows.append(window)
                        used_dexscreener = False
                        market_pair["_hunter_price_change_source"] = (
                            "dexscreener_exact_pool_price_change"
                            if used_dexscreener
                            else "solana_tracker_provider_price_change"
                        )
                        market_pair["_hunter_price_change_window_sources"] = {
                            window: (
                                "dexscreener"
                                if dex_changes[window] is not None
                                else "solana_tracker"
                                if provider_changes[window] is not None
                                else "unavailable"
                            )
                            for window in ("m5", "h1")
                        }
                        market_pair["_hunter_price_change_observed_at"] = (
                            observed_at
                        )
                        if dex_error:
                            market_pair["_hunter_price_change_error"] = dex_error
                        LOGGER.info(
                            "Migration optional price changes observed "
                            "mint=%s source=%s m5=%s h1=%s attempts=%s error=%s",
                            token["mint"],
                            market_pair["_hunter_price_change_source"],
                            price_changes.get("m5"), price_changes.get("h1"),
                            dex_attempts,
                            dex_error or "none",
                        )
                    if (
                        token.get("event_id")
                        and market_pair is not None
                        and token.get("dex_pair_available_at") is None
                    ):
                        LOGGER.info(
                            "Migration market data available provider=solana_tracker "
                            "mint=%s event_id=%s pool_id=%s stats_status=%s",
                            token["mint"], token["event_id"],
                            market_pair.get("pairAddress"), market_stats_status,
                        )
                    market_error_text = (
                        str(market_stats_error)[:500]
                        if market_stats_error is not None else None
                    )
                    if market_pair is not None:
                        market_pair["_provider_stats_status"] = market_stats_status
                        market_pair["_provider_stats_error"] = market_error_text
                        market_pair["_provider_response_received_at"] = (
                            observed_at
                        )
                        market_pair["_fdv_method"] = "price_usd_times_token_supply"
                    observation_cursor = connection.execute(
                        """INSERT INTO solana_tracker_token_info_observations
                        (mint,snapshot_id,observed_at,status,risk_fee_total,
                         risk_fees_json,authority_status,
                         authority_evidence_json,bundler_status,bundler_count,
                         bundler_total_balance,bundler_total_percentage,
                         risk_bundlers_json,risk_activity_json,
                         token_profile_json,error,
                         market_stats_status,market_stats_json,market_stats_error)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            token["mint"],
                            token.get("snapshot_id"),
                            observed_at,
                            status,
                            total,
                            _json(fees) if isinstance(fees, dict) else None,
                            authority_evidence["status"],
                            _json(authority_evidence),
                            bundler_status,
                            bundler_count,
                            bundler_total_balance,
                            bundler_total_percentage,
                            _json(bundlers) if isinstance(bundlers, dict) else None,
                            _json(risk_activity)
                            if isinstance(risk_activity, dict) else None,
                            _json(token_profile),
                            error_text,
                            market_stats_status,
                            _json(market_stats) if isinstance(market_stats, dict) else None,
                            market_error_text,
                        ),
                    )
                    if market_pair is not None:
                        from app.collector import load_market_feature_config, write_snapshot
                        provider_pool = _solana_tracker_pool(
                            payload, token["mint"], token.get("pool")
                        )

                        snapshot_id, _pair_address, _has_liquidity = write_snapshot(
                            connection,
                            token["mint"],
                            observed_at,
                            [market_pair],
                            load_market_feature_config(),
                            source_details={
                                "provider": "solana_tracker",
                                "market_stats_status": market_stats_status,
                                "fdv_method": "price_usd_times_token_supply",
                                "fdv_price_usd": market_pair.get("priceUsd"),
                                "fdv_token_supply": (
                                    provider_pool.get("tokenSupply")
                                    if provider_pool is not None else None
                                ),
                            },
                            market_provider="solana_tracker",
                        )
                        connection.execute(
                            """UPDATE migration_enrichment_jobs
                            SET market_provider='solana_tracker',
                                market_pool_id=COALESCE(?,market_pool_id)
                            WHERE mint=? AND event_received_at<=?
                              AND dex_status='pending'""",
                            (market_pair.get("pairAddress"), token["mint"], observed_at),
                        )
                        connection.execute(
                            """UPDATE solana_tracker_token_info_observations
                            SET snapshot_id=? WHERE id=?""",
                            (snapshot_id, observation_cursor.lastrowid),
                        )
                        if missing_dex_price_windows and isinstance(
                            market_pair.get("pairAddress"), str
                        ):
                            connection.execute(
                                """INSERT OR IGNORE INTO callout_price_change_jobs
                                (snapshot_id,mint,pair_address,created_at,
                                 attempts,next_attempt_at,last_error,status,
                                 pair_created_at_ms)
                                VALUES (?,?,?,?,0,?,NULL,'queued',?)""",
                                (
                                    snapshot_id, token["mint"],
                                    market_pair["pairAddress"], observed_at,
                                    observed_at,
                                    market_pair.get("pairCreatedAt"),
                                ),
                            )
                            LOGGER.info(
                                "Queued optional DexScreener price changes "
                                "mint=%s snapshot_id=%s windows=%s",
                                token["mint"], snapshot_id,
                                ",".join(missing_dex_price_windows),
                            )
                        if token.get("event_id"):
                            from app.pumpportal import PumpPortalMigrationWorker

                            migration_row = connection.execute(
                                """SELECT event_id,signature,mint,pool,received_at,event_json
                                FROM pumpportal_migration_event_inbox
                                WHERE event_id=?""",
                                (token["event_id"],),
                            ).fetchone()
                            if migration_row is not None and PumpPortalMigrationWorker._associate_event(
                                connection,
                                (
                                    snapshot_id, token["mint"],
                                    market_pair.get("pairAddress"),
                                ),
                                migration_row,
                            ):
                                connection.execute(
                                    """UPDATE pumpportal_migration_event_inbox
                                    SET processing_status='associated',processed_at=?,
                                        matched_snapshot_id=?,processing_error=NULL,
                                        next_discovery_at=NULL,last_discovery_error=NULL
                                    WHERE event_id=? AND processing_status='pending'""",
                                    (observed_at, snapshot_id, token["event_id"]),
                                )
                        enqueue_latest_callout_recheck(
                            connection,
                            token["mint"],
                            observed_at,
                            reason="solana_tracker_migration_market_data",
                        )
                    if token.get("event_id"):
                        connection.execute(
                            """UPDATE migration_enrichment_jobs
                            SET market_provider='solana_tracker',
                                market_pool_id=COALESCE(?,market_pool_id),
                                dex_first_request_at=COALESCE(
                                    dex_first_request_at,?
                                ),updated_at=? WHERE event_id=?""",
                            (
                                market_pair.get("pairAddress")
                                if market_pair is not None else None,
                                request_started_at, observed_at, token["event_id"],
                            ),
                        )
                        if market_pair is not None:
                            stats_complete = market_stats_status in {
                                "success", "reused"
                            }
                            if market_stats_status == "skipped_preeligibility":
                                terminal_status = "skipped_ineligible"
                                terminal_error = market_error_text
                            elif stats_complete:
                                terminal_status = "complete"
                                terminal_error = None
                            else:
                                # Exact-pool market data was obtained, but the
                                # original /stats endpoint did not return the
                                # required H24 transaction counts.
                                terminal_status = "failed"
                                terminal_error = market_error_text or (
                                    "H24 stats unavailable after /tokens and /stats."
                                )
                            connection.execute(
                                """UPDATE migration_enrichment_jobs
                                SET dex_status=?,
                                    dex_pair_available_at=COALESCE(
                                        dex_pair_available_at,?
                                    ),dex_next_attempt_at=NULL,
                                    dex_last_error=?,updated_at=?
                                WHERE event_id=?""",
                                (
                                    terminal_status, observed_at, terminal_error,
                                    observed_at, token["event_id"],
                                ),
                            )
                        elif (
                            market_stats_status == "pending_index"
                            and dex_attempt_number
                            >= MAX_MIGRATION_POOL_INDEX_ATTEMPTS_PER_MINT
                        ):
                            terminal_error = (
                                "Solana Tracker did not index the exact "
                                "migration pool after "
                                f"{MAX_MIGRATION_POOL_INDEX_ATTEMPTS_PER_MINT} "
                                "lookups."
                            )
                            connection.execute(
                                """UPDATE migration_enrichment_jobs
                                SET dex_status='failed',dex_next_attempt_at=NULL,
                                    dex_last_error=?,updated_at=?
                                WHERE event_id=?""",
                                (terminal_error, observed_at, token["event_id"]),
                            )
                            connection.execute(
                                """UPDATE pumpportal_migration_event_inbox
                                SET processing_status='failed_market_data_unavailable',
                                    processed_at=?,processing_error=?,
                                    next_discovery_at=NULL,last_discovery_error=NULL
                                WHERE event_id=? AND processing_status IN
                                    ('pending','associated')""",
                                (observed_at, terminal_error, token["event_id"]),
                            )
                            LOGGER.warning(
                                "Migration exact-pool lookup budget exhausted "
                                "mint=%s event_id=%s attempts=%s",
                                token["mint"], token["event_id"],
                                dex_attempt_number,
                            )
                        else:
                            retry_at = stage_retry_at(dex_attempt_number)
                            connection.execute(
                                """UPDATE migration_enrichment_jobs
                                SET dex_status='pending',dex_next_attempt_at=?,
                                    dex_last_error=?,updated_at=?
                                WHERE event_id=?""",
                                (
                                    retry_at,
                                    market_error_text or
                                    "Solana Tracker exact migration market data is not complete.",
                                    observed_at, token["event_id"],
                                ),
                            )
                    if status == "success" and (
                        token.get("event_id")
                        or token.get("migration_event_at")
                    ):
                        enqueue_latest_callout_recheck(
                            connection,
                            token["mint"],
                            observed_at,
                            reason="solana_tracker_eligibility_evidence",
                        )
                    # Ordinary candidate and callout-watch requests keep their
                    # existing budgets. A migration whose exact pool is not
                    # indexed uses the same bounded backoff as its dex stage.
                    next_attempt = (
                        observed_time + timedelta(
                            seconds=_callout_watch_interval_seconds(
                                token.get("watch_started_at"), observed_time
                            )
                        )
                        if token.get("callout_watch")
                        else datetime.fromisoformat(TOKEN_INFO_TERMINAL_SCHEDULE_AT)
                    )
                    if (
                        token.get("migration_pending")
                        and market_stats_status == "pending_index"
                        and dex_attempt_number
                        < MAX_MIGRATION_POOL_INDEX_ATTEMPTS_PER_MINT
                    ):
                        next_attempt = datetime.fromisoformat(retry_at)
                    connection.execute(
                        """UPDATE solana_tracker_token_info_schedule
                        SET next_attempt_at=?,updated_at=? WHERE mint=?""",
                        (next_attempt.isoformat(), observed_at, token["mint"]),
                    )
                    if token.get("callout_watch"):
                        if market_pair is not None:
                            connection.execute(
                                """UPDATE callout_observation_watch_state
                                SET last_successful_observation_ts=?,
                                    next_attempt_at=NULL,consecutive_failures=0,
                                    last_error=NULL,coverage_status='tracking',
                                    updated_at=? WHERE mint=?""",
                                (observed_at, observed_at, token["mint"]),
                            )
                        else:
                            connection.execute(
                                """UPDATE callout_observation_watch_state
                                SET next_attempt_at=?,
                                    consecutive_failures=consecutive_failures+1,
                                    last_error=?,updated_at=? WHERE mint=?""",
                                (
                                    next_attempt.isoformat(),
                                    error_text or market_error_text or
                                    "Solana Tracker did not return the callout pool.",
                                    observed_at,
                                    token["mint"],
                                ),
                            )
                    if token.get("event_id"):
                        fee_stage_status = (
                            "complete" if status == "success" else "pending"
                        )
                        connection.execute(
                            """UPDATE migration_enrichment_jobs
                            SET fee_first_request_at=COALESCE(
                                    fee_first_request_at,?
                                ),
                                fee_status=?,
                                fee_data_received_at=CASE WHEN ?='success'
                                    THEN COALESCE(fee_data_received_at,?)
                                    ELSE fee_data_received_at END,
                                fee_next_attempt_at=?,fee_last_error=?,updated_at=?
                            WHERE event_id=?""",
                            (
                                request_started_at,
                                fee_stage_status,
                                status,
                                observed_at,
                                None if fee_stage_status == "complete"
                                else next_attempt.isoformat(),
                                None if status == "success" else error_text,
                                observed_at,
                                token["event_id"],
                            ),
                        )

            run_write_transaction(
                connection, "persist_token_info_results",
                persist_token_info_results,
                component="solana_tracker_collection",
            )
        finally:
            connection.close()
        return failures, len(results)

    def _request_kol_holder_scan_page(self, now):
        connection = self._connect_db()
        try:
            job = connection.execute(
                """SELECT mint,status,cursor,pages_fetched,total_holders,
                          matched_wallets_json,tracked_wallets_json,attempts
                FROM solana_tracker_kol_holder_scans
                WHERE status='pending'
                  AND datetime(next_attempt_at)<=datetime(?)
                ORDER BY datetime(next_attempt_at),requested_at,mint
                LIMIT 1""",
                (now.isoformat(),),
            ).fetchone()
            if job is None:
                return 0
            original_wallets_json = job["tracked_wallets_json"] or "[]"
            tracked_wallets = [
                row[0] for row in connection.execute(
                    "SELECT address FROM tracked_kol_wallets ORDER BY address"
                )
            ]
            tracked_wallets_json = _json(tracked_wallets)
            if (
                not tracked_wallets
                or any(not is_solana_public_key(wallet) for wallet in tracked_wallets)
            ):
                error = "tracked KOL wallet roster is unavailable or invalid."
                run_write_transaction(
                    connection,
                    "defer_kol_holder_scan_without_roster",
                    lambda: connection.execute(
                        """UPDATE solana_tracker_kol_holder_scans
                        SET status='unavailable',last_error=?
                        WHERE mint=? AND status='pending'
                          AND cursor IS ? AND tracked_wallets_json=?""",
                        (error, job["mint"], job["cursor"], original_wallets_json),
                    ),
                    component="solana_tracker_collection",
                )
                LOGGER.warning(
                    "Solana Tracker KOL holder scan deferred mint=%s "
                    "reason=tracked_kol_roster_unavailable",
                    job["mint"],
                )
                return 1
            mint = job["mint"]
            state_cursor = job["cursor"]
            pages_fetched = int(job["pages_fetched"] or 0)
            total_holders = job["total_holders"]
            attempt_count = int(job["attempts"] or 0)
            try:
                previous_matches = json.loads(
                    job["matched_wallets_json"] or "[]"
                )
            except (TypeError, json.JSONDecodeError):
                previous_matches = None

            roster_changed = original_wallets_json != tracked_wallets_json
            matches_valid = (
                isinstance(previous_matches, list)
                and all(
                    isinstance(wallet, str) and wallet in tracked_wallets
                    for wallet in previous_matches
                )
            )
            if roster_changed:
                def reset_holder_scan_state():
                    cursor_result = connection.execute(
                        """UPDATE solana_tracker_kol_holder_scans
                        SET cursor=NULL,pages_fetched=0,total_holders=NULL,
                            matched_wallets_json='[]',tracked_wallets_json=?,
                            requested_at=?,next_attempt_at=?,attempts=0,
                            last_error=NULL
                        WHERE mint=? AND status='pending'
                          AND cursor IS ? AND tracked_wallets_json=?""",
                        (
                            tracked_wallets_json, now.isoformat(),
                            now.isoformat(), mint, state_cursor,
                            original_wallets_json,
                        ),
                    )
                    return cursor_result.rowcount

                reset_rows, _ = run_write_transaction(
                    connection,
                    "reset_kol_holder_scan_roster",
                    reset_holder_scan_state,
                    component="solana_tracker_collection",
                )
                if reset_rows != 1:
                    return 0
                state_cursor = None
                pages_fetched = 0
                total_holders = None
                previous_matches = []
                LOGGER.info(
                    "Solana Tracker KOL holder scan restarted with current "
                    "roster mint=%s",
                    mint,
                )
                matches_valid = True
                attempt_count = 0
            elif pages_fetched > 0:
                status = (
                    "matched"
                    if matches_valid and len(set(previous_matches)) >= 2
                    else "complete" if matches_valid
                    else "unavailable"
                )
                observed_at = now.isoformat() if status != "unavailable" else None
                error = (
                    None if matches_valid
                    else "Stored holder scan results are malformed."
                )
                run_write_transaction(
                    connection,
                    "finalize_existing_kol_holder_scan",
                    lambda: connection.execute(
                        """UPDATE solana_tracker_kol_holder_scans
                        SET status=?,observed_at=?,cursor=NULL,
                            matched_wallets_json=?,tracked_wallets_json=?,
                            last_error=?
                        WHERE mint=? AND status='pending'
                          AND cursor IS ? AND tracked_wallets_json=?""",
                        (
                            status, observed_at,
                            _json(sorted(set(previous_matches)))
                            if matches_valid else "[]",
                            tracked_wallets_json, error, mint, state_cursor,
                            original_wallets_json,
                        ),
                    ),
                    component="solana_tracker_collection",
                )
                LOGGER.info(
                    "Solana Tracker KOL holder scan finalized without another "
                    "request mint=%s status=%s",
                    mint, status,
                )
                return 1
            elif attempt_count > 0:
                error = "A previous holder request failed; it will not be retried."
                run_write_transaction(
                    connection,
                    "finalize_failed_kol_holder_scan",
                    lambda: connection.execute(
                        """UPDATE solana_tracker_kol_holder_scans
                        SET status='unavailable',observed_at=NULL,
                            cursor=NULL,matched_wallets_json='[]',
                            tracked_wallets_json=?,last_error=?
                        WHERE mint=? AND status='pending'
                          AND cursor IS ? AND tracked_wallets_json=?""",
                        (
                            tracked_wallets_json, error, mint, state_cursor,
                            original_wallets_json,
                        ),
                    ),
                    component="solana_tracker_collection",
                )
                LOGGER.warning(
                    "Solana Tracker KOL holder scan marked unavailable "
                    "without another request mint=%s",
                    mint,
                )
                return 1
            elif not matches_valid or state_cursor is not None:
                def reset_unstarted_holder_scan():
                    cursor_result = connection.execute(
                        """UPDATE solana_tracker_kol_holder_scans
                        SET cursor=NULL,pages_fetched=0,total_holders=NULL,
                            matched_wallets_json='[]',tracked_wallets_json=?,
                            requested_at=?,next_attempt_at=?,attempts=0,
                            last_error=NULL
                        WHERE mint=? AND status='pending'
                          AND cursor IS ? AND tracked_wallets_json=?""",
                        (
                            tracked_wallets_json, now.isoformat(),
                            now.isoformat(), mint, state_cursor,
                            original_wallets_json,
                        ),
                    )
                    return cursor_result.rowcount

                reset_rows, _ = run_write_transaction(
                    connection,
                    "reset_unstarted_kol_holder_scan",
                    reset_unstarted_holder_scan,
                    component="solana_tracker_collection",
                )
                if reset_rows != 1:
                    return 0
                state_cursor = None
                previous_matches = []
        finally:
            connection.close()

        try:
            page = self.api_client.get_token_holders_page(
                mint, limit=KOL_HOLDER_PAGE_SIZE, cursor=None
            )
            if not isinstance(page, dict):
                raise SolanaTrackerError(
                    "Solana Tracker returned a non-object holder page."
                )
            accounts = page.get("accounts")
            has_more = page.get("hasMore")
            next_cursor = page.get("cursor")
            total_holders = page.get("total")
            if (
                not isinstance(accounts, list)
                or not isinstance(has_more, bool)
                or isinstance(total_holders, bool)
                or not isinstance(total_holders, int)
                or total_holders < 0
                or (
                    has_more
                    and (
                        not isinstance(next_cursor, str)
                        or not next_cursor.strip()
                    )
                )
            ):
                raise SolanaTrackerError(
                    "Solana Tracker returned an invalid paginated holder page."
                )
            matches = set(previous_matches)
            tracked_set = set(tracked_wallets)
            for account in accounts:
                if not isinstance(account, dict):
                    raise SolanaTrackerError(
                        "Solana Tracker holder page contained an invalid account."
                    )
                wallet = account.get("wallet")
                if not is_solana_public_key(wallet):
                    raise SolanaTrackerError(
                        "Solana Tracker holder page contained an invalid wallet."
                    )
                if wallet in tracked_set:
                    amount = _finite_number(account.get("amount"))
                    if amount is None:
                        raise SolanaTrackerError(
                            "Solana Tracker holder page omitted a tracked "
                            "wallet's token amount."
                        )
                    if amount > 0:
                        matches.add(wallet)
            pages_fetched += 1
            status = "matched" if len(matches) >= 2 else "complete"
            observed_at = now.isoformat()
            connection = self._connect_db()
            try:
                def persist_holder_page():
                    cursor_result = connection.execute(
                        """UPDATE solana_tracker_kol_holder_scans
                        SET status=?,requested_at=?,observed_at=?,cursor=NULL,
                            pages_fetched=?,total_holders=?,
                            matched_wallets_json=?,tracked_wallets_json=?,
                            attempts=0,last_error=NULL
                        WHERE mint=? AND status='pending'
                          AND cursor IS ? AND tracked_wallets_json=?""",
                        (
                            status, now.isoformat(), observed_at, pages_fetched,
                            total_holders, _json(sorted(matches)),
                            tracked_wallets_json, mint, state_cursor,
                            tracked_wallets_json,
                        ),
                    )
                    return cursor_result.rowcount

                persisted, _ = run_write_transaction(
                    connection,
                    "persist_kol_holder_scan_page",
                    persist_holder_page,
                    component="solana_tracker_collection",
                )
            finally:
                connection.close()
            if not persisted:
                LOGGER.info(
                    "Solana Tracker KOL holder page ignored because its "
                    "scan state changed mint=%s",
                    mint,
                )
                return 0
            LOGGER.info(
                "Solana Tracker KOL holder scan mint=%s status=%s "
                "matched_wallets=%s pages_fetched=%s total_holders=%s "
                "has_more=%s",
                mint, status, len(matches), pages_fetched, total_holders,
                has_more,
            )
            return 1
        except (SolanaTrackerError, ValueError) as error:
            connection = self._connect_db()
            try:
                run_write_transaction(
                    connection,
                    "record_kol_holder_scan_failure",
                    lambda: connection.execute(
                        """UPDATE solana_tracker_kol_holder_scans
                        SET status='unavailable',attempts=attempts+1,
                            last_error=?
                        WHERE mint=? AND status='pending'
                          AND cursor IS ? AND tracked_wallets_json=?""",
                        (
                            f"{type(error).__name__}: {error}"[:500],
                            mint, state_cursor, tracked_wallets_json,
                        ),
                    ),
                    component="solana_tracker_collection",
                )
            finally:
                connection.close()
            LOGGER.warning(
                "Solana Tracker KOL holder scan failed mint=%s "
                "pages_fetched=%s error=%s",
                mint, pages_fetched, type(error).__name__,
            )
            return 1


    def collect_once(self, *, now=None):
        now = now or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        now = now.astimezone(timezone.utc)
        discovery = {
            "status": "disabled",
            "requests": 0,
            "records_returned": 0,
            "candidates_added": 0,
        }
        connection = self._connect_db()
        try:
            connection.row_factory = sqlite3.Row
            tokens = self._eligible_tokens(connection, now)
        finally:
            connection.close()
        counts = {
            "eligible_tokens": len(tokens),
            "discovery_requests": discovery["requests"],
            "discovery_status": discovery["status"],
            "discovery_records": discovery["records_returned"],
            "discovery_candidates_added": discovery["candidates_added"],
            "token_info_requests": 0,
            "token_info_failures": 0,
            "search_requests": 0,
        }
        counts["search_requests"] = self._request_migration_search(tokens, now)
        if counts["search_requests"]:
            connection = self._connect_db()
            try:
                tokens = self._eligible_tokens(connection, now)
            finally:
                connection.close()
        tokens = [
            token for token in tokens
            if token.get("search_status") == "complete"
            and token.get("migration_pending")
        ]
        if not tokens:
            LOGGER.info(
                "Solana Tracker token-info pass has no search-approved tokens; "
                "discovery_status=%s records=%s",
                discovery["status"], discovery["records_returned"],
            )
        failures, requested = self._request_token_info(tokens, now)
        counts["token_info_requests"] = requested
        counts["token_info_failures"] = failures
        self._request_kol_holder_scan_page(now)
        return counts

    def _run(self):
        while not self.stop_event.is_set():
            try:
                result = self.collect_once()
                print(
                    "Solana Tracker collection "
                    f"eligible_tokens={result['eligible_tokens']} "
                    f"discovery={result['discovery_status']}:"
                    f"{result['discovery_records']} "
                    f"new_candidates={result['discovery_candidates_added']} "
                    f"token_info_requests={result['token_info_requests']} "
                    f"token_info_failures={result['token_info_failures']}",
                    flush=True,
                )
            except Exception:
                import traceback

                print(
                    "Solana Tracker collection pass failed:\r\n"
                    f"{traceback.format_exc()}",
                    flush=True,
                )
            self.stop_event.wait(TOKEN_INFO_CHECK_INTERVAL_SECONDS)

    def start(self):
        if self._thread is not None:
            raise RuntimeError("Solana Tracker collection worker is already started.")
        self._thread = threading.Thread(
            target=self._run,
            name="solana-tracker-collector",
            daemon=True,
        )
        self._thread.start()

    def close(self):
        if self._thread is not None:
            self.stop_event.set()
            self._thread.join(timeout=60)
            if self._thread.is_alive():
                return False
        if self._owns_api_client:
            self.api_client.close()
        return True
