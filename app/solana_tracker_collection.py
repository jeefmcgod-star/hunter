import json
import logging
import math
import sqlite3
import threading
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit, urlunsplit

from app.db import (
    DB_PATH,
    connect,
    is_sqlite_lock_error,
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
# Do not spend Solana Tracker requests after a callout has been sent.
# Post-callout outcome coverage may remain incomplete as a result.
MAX_CALLOUT_WATCH_TOKEN_INFO_ATTEMPTS_PER_MINT = 0
MAX_CANDIDATE_POOL_STATS_FAILURES = 1
MAX_MIGRATION_POOL_STATS_FAILURES = 1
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
RUGCHECK_RECHECK_SECONDS = 5
PREMIGRATION_MIN_FEES_PAID_SOL = 2.5
PREMIGRATION_EVIDENCE_RETRY_SECONDS = 5
RUGCHECK_REFRESH_REASONS = frozenset({
    "no_exact_mint_rugcheck_observation_as_of_decision",
    "rugcheck_observation_invalid_or_stale",
    "holder_concentration_coverage_incomplete",
})
LOGGER = logging.getLogger(__name__)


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
        ("5m", "m5"), ("1h", "h1"), ("4h", "h4"),
        ("6h", "h6"), ("24h", "h24"),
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
        # Only durable jobs created while persisting a validated PumpPortal
        # migration event may trigger Solana Tracker HTTP requests.
        enrichment_ready = connection.execute(
            """SELECT 1 FROM sqlite_master
            WHERE type='table' AND name='migration_enrichment_jobs'"""
        ).fetchone() is not None
        event_rows = connection.execute(
            """SELECT j.event_id,j.mint,j.pool,j.search_status,
                      j.search_attempt_count,j.search_fee_total,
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
                AND json_valid(pp.event_json)
                AND json_extract(pp.event_json,'$.txType')='migrate'
                AND json_extract(pp.event_json,'$.mint')=j.mint
                AND json_extract(pp.event_json,'$.pool')=j.pool
                AND pp.signature IS NOT NULL
               WHERE (
                   (j.search_status='pending'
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
               ORDER BY datetime(j.event_received_at),j.event_id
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
        return sorted(
            event_tokens,
            key=lambda item: (
                not bool(item.get("search_pending")),
                item.get("migration_event_at") or "",
                item["mint"],
            ),
        )[:self.pool_limit]

    def _eligible_premigration_tokens(self, connection, now):
        connection.row_factory = sqlite3.Row
        cutoff = (now - timedelta(minutes=60)).isoformat()
        rows = connection.execute(
            """SELECT j.event_id,j.mint,j.pool,j.search_status,
                      j.search_attempt_count,j.search_fee_total,
                      j.fee_status,j.dex_status,j.fee_attempt_count,
                      j.dex_attempt_count,j.dex_last_error,
                      j.event_received_at AS migration_event_at,
                      e.event_id AS creation_event_id,
                      e.event_json AS creation_event_json,
                      (SELECT s.id FROM snapshots s WHERE s.mint=j.mint
                       ORDER BY datetime(s.ts) DESC,s.id DESC LIMIT 1) AS snapshot_id,
                      (SELECT s.market_cap_usd FROM snapshots s WHERE s.mint=j.mint
                       ORDER BY datetime(s.ts) DESC,s.id DESC LIMIT 1) AS market_cap_usd
               FROM migration_enrichment_jobs j
               JOIN pumpportal_token_creation_event_inbox e
                 ON j.event_id='pre:'||e.event_id
                AND e.mint=j.mint
                AND e.processing_status='candidate_saved'
                AND json_valid(e.event_json)
                AND json_extract(e.event_json,'$.txType')='create'
                AND json_extract(e.event_json,'$.mint')=e.mint
                AND json_extract(e.event_json,'$.signature')=e.event_id
               JOIN pumpportal_curve_tracking curve ON curve.mint=j.mint
               WHERE curve.migration_seen=0
                 AND datetime(e.received_at)>datetime(?)
                 AND datetime(e.received_at)<=datetime(?)
                 AND (
                     (j.search_status='pending'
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
               ORDER BY datetime(j.updated_at),
                        datetime(j.event_received_at),j.event_id
               LIMIT ?""",
            (
                cutoff, now.isoformat(), now.isoformat(), now.isoformat(),
                now.isoformat(), self.pool_limit,
            ),
        ).fetchall()
        tokens = []
        for row in rows:
            item = dict(row)
            item["premigration_pending"] = int(
                item["search_status"] == "complete"
                and (
                    item.get("fee_status") == "pending"
                    or item.get("dex_status") == "pending"
                )
            )
            item["search_pending"] = int(item["search_status"] == "pending")
            tokens.append(item)
        return tokens

    def _terminalize_premigration_job(self, event_id, reason, now):
        connection = self._connect_db()
        try:
            reason = str(reason)[:500]

            def persist_terminal_status():
                connection.execute(
                    """UPDATE migration_enrichment_jobs
                    SET search_status=CASE WHEN search_status='pending'
                            THEN 'rejected' ELSE search_status END,
                        search_next_attempt_at=NULL,
                        search_last_error=CASE WHEN search_status='pending'
                            THEN ? ELSE search_last_error END,
                        fee_status=CASE WHEN fee_status='pending'
                            THEN 'skipped_eligibility' ELSE fee_status END,
                        fee_next_attempt_at=NULL,
                        fee_last_error=CASE WHEN fee_status='pending'
                            THEN ? ELSE fee_last_error END,
                        dex_status=CASE WHEN dex_status='pending'
                            THEN 'skipped_eligibility' ELSE dex_status END,
                        dex_next_attempt_at=NULL,
                        dex_last_error=CASE WHEN dex_status='pending'
                            THEN ? ELSE dex_last_error END,
                        holder_status=CASE WHEN holder_status='pending'
                            THEN 'skipped_eligibility' ELSE holder_status END,
                        holder_next_attempt_at=NULL,
                        holder_last_error=CASE WHEN holder_status='pending'
                            THEN ? ELSE holder_last_error END,
                        updated_at=?
                    WHERE event_id=?""",
                    (
                        reason, reason, reason, reason,
                        now.isoformat(), event_id,
                    ),
                )

            run_write_transaction(
                connection,
                "terminalize_premigration_job",
                persist_terminal_status,
                component="solana_tracker_collection",
            )
        finally:
            connection.close()

    def _defer_premigration_job(self, event_id, reason, now):
        connection = self._connect_db()
        try:
            retry_at = (
                now + timedelta(seconds=PREMIGRATION_EVIDENCE_RETRY_SECONDS)
            ).isoformat()
            reason = str(reason)[:500]

            def persist_deferred_status():
                return connection.execute(
                    """UPDATE migration_enrichment_jobs
                    SET search_next_attempt_at=?,search_last_error=?,
                        updated_at=?
                    WHERE event_id=? AND search_status='pending'""",
                    (retry_at, reason, now.isoformat(), event_id),
                ).rowcount

            changed, _ = run_write_transaction(
                connection,
                "defer_premigration_job",
                persist_deferred_status,
                component="solana_tracker_collection",
            )
            return changed
        finally:
            connection.close()

    def _restore_verified_premigration_jobs(self, now):
        connection = self._connect_db()
        try:
            cutoff = (now - timedelta(minutes=60)).isoformat()
            now_value = now.isoformat()

            def restore():
                return connection.execute(
                    """UPDATE migration_enrichment_jobs
                    SET search_status='pending',search_next_attempt_at=?,
                        search_fee_total=NULL,search_data_received_at=NULL,
                        search_last_error=NULL,
                        fee_status=CASE WHEN fee_status='skipped_eligibility'
                            THEN 'pending' ELSE fee_status END,
                        fee_next_attempt_at=CASE
                            WHEN fee_status='skipped_eligibility' THEN ?
                            ELSE fee_next_attempt_at END,
                        fee_last_error=CASE
                            WHEN fee_status='skipped_eligibility' THEN NULL
                            ELSE fee_last_error END,
                        dex_status=CASE WHEN dex_status='skipped_eligibility'
                            THEN 'pending' ELSE dex_status END,
                        dex_next_attempt_at=CASE
                            WHEN dex_status='skipped_eligibility' THEN ?
                            ELSE dex_next_attempt_at END,
                        dex_last_error=CASE
                            WHEN dex_status='skipped_eligibility' THEN NULL
                            ELSE dex_last_error END,
                        holder_status=CASE
                            WHEN holder_status='skipped_eligibility'
                            THEN 'pending' ELSE holder_status END,
                        holder_next_attempt_at=CASE
                            WHEN holder_status='skipped_eligibility' THEN ?
                            ELSE holder_next_attempt_at END,
                        holder_last_error=CASE
                            WHEN holder_status='skipped_eligibility' THEN NULL
                            ELSE holder_last_error END,
                        updated_at=?
                    WHERE event_id LIKE 'pre:%'
                      AND search_status='rejected'
                      AND search_attempt_count=0
                      AND search_first_request_at IS NULL
                      AND search_last_error LIKE
                          'premigration_rugcheck_unsupported:%'
                      AND EXISTS (
                          SELECT 1 FROM pumpportal_token_creation_event_inbox
                              creation
                          WHERE creation.event_id=
                                    substr(migration_enrichment_jobs.event_id,5)
                            AND creation.mint=migration_enrichment_jobs.mint
                            AND creation.processing_status='candidate_saved'
                            AND datetime(creation.received_at)>datetime(?)
                            AND datetime(creation.received_at)<=datetime(?)
                      )
                      AND EXISTS (
                          SELECT 1 FROM mint_creation_observations verified
                          WHERE verified.mint=migration_enrichment_jobs.mint
                            AND verified.verification_status='verified'
                            AND verified.block_time IS NOT NULL
                            AND datetime(verified.block_time)>=datetime(?)
                            AND datetime(verified.block_time)<=datetime(?)
                            AND datetime(verified.observed_at)<=datetime(?)
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM pumpportal_curve_tracking curve
                          WHERE curve.mint=migration_enrichment_jobs.mint
                            AND curve.migration_seen=1
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM pumpportal_migration_event_inbox event
                          WHERE event.mint=migration_enrichment_jobs.mint
                            AND event.processing_status NOT LIKE 'rejected%'
                      )""",
                    (
                        now_value, now_value, now_value, now_value, now_value,
                        cutoff, now_value, cutoff, now_value, now_value,
                    ),
                ).rowcount

            restored, _ = run_write_transaction(
                connection,
                "restore_verified_premigration_jobs",
                restore,
                component="solana_tracker_collection",
            )
            return restored
        finally:
            connection.close()

    def _expire_premigration_jobs(self, now):
        cutoff = (now - timedelta(minutes=60)).isoformat()
        connection = self._connect_db()
        try:
            def terminalize_expired():
                cursor = connection.execute(
                    """UPDATE migration_enrichment_jobs
                    SET search_status=CASE WHEN search_status='pending'
                            THEN 'rejected' ELSE search_status END,
                        search_next_attempt_at=NULL,
                        search_last_error=CASE
                            WHEN search_status='pending'
                             AND EXISTS (
                                SELECT 1 FROM pumpportal_curve_tracking curve
                                WHERE curve.mint=migration_enrichment_jobs.mint
                                  AND curve.migration_seen=1
                             )
                            THEN 'premigration_superseded_by_migration'
                            WHEN search_status='pending'
                            THEN 'premigration_age_window_expired'
                            ELSE search_last_error END,
                        fee_status=CASE WHEN fee_status='pending'
                            THEN 'skipped_eligibility' ELSE fee_status END,
                        fee_next_attempt_at=NULL,
                        fee_last_error=CASE WHEN fee_status='pending'
                            THEN 'premigration eligibility window closed'
                            ELSE fee_last_error END,
                        dex_status=CASE WHEN dex_status='pending'
                            THEN 'skipped_eligibility' ELSE dex_status END,
                        dex_next_attempt_at=NULL,
                        dex_last_error=CASE WHEN dex_status='pending'
                            THEN 'premigration eligibility window closed'
                            ELSE dex_last_error END,
                        holder_status=CASE WHEN holder_status='pending'
                            THEN 'skipped_eligibility' ELSE holder_status END,
                        holder_next_attempt_at=NULL,
                        holder_last_error=CASE WHEN holder_status='pending'
                            THEN 'premigration eligibility window closed'
                            ELSE holder_last_error END,
                        updated_at=?
                    WHERE event_id LIKE 'pre:%'
                      AND (
                        EXISTS (
                            SELECT 1 FROM pumpportal_curve_tracking curve
                            WHERE curve.mint=migration_enrichment_jobs.mint
                              AND curve.migration_seen=1
                        )
                        OR EXISTS (
                            SELECT 1 FROM pumpportal_migration_event_inbox event
                            WHERE event.mint=migration_enrichment_jobs.mint
                              AND event.processing_status NOT LIKE 'rejected%'
                        )
                        OR EXISTS (
                            SELECT 1 FROM pumpportal_token_creation_event_inbox
                                creation
                            WHERE creation.event_id=
                                      substr(migration_enrichment_jobs.event_id,5)
                              AND datetime(creation.received_at)<=datetime(?)
                        )
                      )
                      AND (
                        search_status='pending'
                        OR fee_status='pending'
                        OR dex_status='pending'
                        OR holder_status='pending'
                      )""",
                    (now.isoformat(), cutoff),
                )
                return cursor.rowcount

            result, _ = run_write_transaction(
                connection,
                "expire_premigration_jobs",
                terminalize_expired,
                component="solana_tracker_collection",
            )
            return result
        finally:
            connection.close()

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
                connection,
                {"mint": token["mint"], "ts": now.isoformat()},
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
                retry_at = (
                    now + timedelta(seconds=RUGCHECK_RECHECK_SECONDS)
                ).isoformat()
                requested_at = datetime.now(timezone.utc).isoformat()

                def defer_for_rugcheck():
                    connection.execute(
                        """UPDATE migration_enrichment_jobs
                        SET search_next_attempt_at=?,
                            search_last_error=?,
                            holder_status=CASE
                              WHEN holder_status IN ('complete','failed')
                                THEN 'pending' ELSE holder_status END,
                            holder_next_attempt_at=CASE
                              WHEN holder_status IN ('complete','failed')
                                THEN ?
                              WHEN holder_status='pending'
                                THEN COALESCE(holder_next_attempt_at,?)
                              ELSE holder_next_attempt_at END,
                            holder_last_error=CASE
                              WHEN holder_status IN ('complete','failed')
                                THEN 'fresh_rugcheck_required_for_migration_search'
                              ELSE holder_last_error END,
                            updated_at=?
                        WHERE event_id=? AND search_status='pending'""",
                        (
                            retry_at,
                            f"RugCheck must pass before Solana Tracker search: {reason}"[:500],
                            requested_at,
                            requested_at,
                            requested_at,
                            token["event_id"],
                        ),
                    )

                run_write_transaction(
                    connection,
                    "defer_migration_for_fresh_rugcheck",
                    defer_for_rugcheck,
                    component="solana_tracker_collection",
                )
                LOGGER.info(
                    "Solana Tracker /search deferred until fresh RugCheck "
                    "evidence is available mint=%s event_id=%s retry_at=%s "
                    "reason=%s",
                    token["mint"], token["event_id"],
                    retry_at, reason,
                )
                return 0
        finally:
            connection.close()

        request_started_at = datetime.now(timezone.utc)
        try:
            search_result = self.api_client.search_tokens(
                token["mint"], limit=100,
            )
            status, total, reason = _search_fee_result(
                search_result, token["mint"]
            )
        except SolanaTrackerError as error:
            status, total, reason = (
                "pending", None, f"solana_tracker_search_error:{error}"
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
                attempt = _safe_attempt_count(row["search_attempt_count"]) + 1
                retry_at = (
                    None if status in {"passed", "rejected"}
                    else stage_retry_at(attempt)
                )
                connection.execute(
                    """UPDATE migration_enrichment_jobs
                    SET search_status=?,
                        search_attempt_count=search_attempt_count+1,
                        search_first_request_at=COALESCE(
                            search_first_request_at,?
                        ),
                        search_data_received_at=CASE WHEN ? IN
                            ('passed','rejected') THEN ? ELSE
                            search_data_received_at END,
                        search_next_attempt_at=?,search_fee_total=?,
                        search_last_error=?,updated_at=?
                    WHERE event_id=? AND search_status='pending'""",
                    (
                        "complete" if status == "passed" else status,
                        request_started_at.isoformat(),
                        status, received_at.isoformat(), retry_at, total,
                        None if status == "passed" else reason,
                        received_at.isoformat(), token["event_id"],
                    ),
                )
                if status == "rejected":
                    connection.execute(
                        """UPDATE migration_enrichment_jobs
                        SET fee_status=CASE WHEN fee_status='pending'
                                THEN 'skipped_fee_minimum' ELSE fee_status END,
                            fee_next_attempt_at=NULL,
                            dex_status=CASE WHEN dex_status='pending'
                                THEN 'skipped_fee_minimum' ELSE dex_status END,
                            dex_next_attempt_at=NULL
                        WHERE event_id=?""",
                        (token["event_id"],),
                    )
                    connection.execute(
                        """UPDATE pumpportal_migration_event_inbox
                        SET processing_status='rejected_eligibility',
                            processed_at=?,processing_error=?,
                            next_discovery_at=NULL,last_discovery_error=NULL
                        WHERE event_id=?
                          AND processing_status IN ('pending','associated')""",
                        (
                            received_at.isoformat(),
                            f"Migration fee eligibility rejected: {reason}"[:500],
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

    def _request_premigration_search(self, tokens, now):
        from app.callouts import (
            _premigration_rug_gate,
            _premigration_token_age_gate,
        )

        token = None
        for candidate in tokens:
            if not candidate.get("search_pending"):
                continue
            gate_connection = self._connect_db()
            try:
                gate_snapshot = {
                    "mint": candidate["mint"],
                    "ts": now.isoformat(),
                }
                gate = _premigration_rug_gate(
                    gate_connection, gate_snapshot,
                )
                age_gate = _premigration_token_age_gate(
                    gate_connection, gate_snapshot
                )
            finally:
                gate_connection.close()
            if gate.get("status") == "PASS" and age_gate.get("status") == "PASS":
                token = candidate
                break

            if (
                gate.get("status") == "FAIL"
                or age_gate.get("status") == "FAIL"
            ):
                if gate.get("status") == "FAIL":
                    detail = ",".join(gate.get("reasons") or [])
                    detail = detail or gate.get("reason")
                    prefix = "premigration_rugcheck_fail"
                else:
                    detail = age_gate.get("reason")
                    prefix = "premigration_token_age_fail"
                reason = f"{prefix}:{detail or 'eligibility_failed'}"
                self._terminalize_premigration_job(
                    candidate["event_id"], reason, now
                )
                LOGGER.info(
                    "Pre-migration candidate rejected before Solana Tracker "
                    "search mint=%s event_id=%s reason=%s",
                    candidate["mint"], candidate["event_id"], reason,
                )
                continue

            if (
                gate.get("status") == "UNSUPPORTED"
                or age_gate.get("status") == "UNSUPPORTED"
            ):
                reason = (
                    "premigration_evidence_pending:"
                    f"rugcheck={gate.get('reason') or gate.get('status')};"
                    f"age={age_gate.get('reason') or age_gate.get('status')}"
                )
                self._defer_premigration_job(
                    candidate["event_id"], reason, now
                )
                LOGGER.info(
                    "Pre-migration candidate deferred until required "
                    "evidence is available mint=%s event_id=%s reason=%s",
                    candidate["mint"], candidate["event_id"], reason,
                )
                continue

            reason = "premigration_gate_returned_invalid_status"
            self._terminalize_premigration_job(
                candidate["event_id"], reason, now
            )
            LOGGER.error(
                "Pre-migration candidate rejected after invalid gate status "
                "mint=%s event_id=%s rugcheck_status=%s age_status=%s",
                candidate["mint"], candidate["event_id"],
                gate.get("status"), age_gate.get("status"),
            )

        if token is None:
            return 0

        request_started_at = datetime.now(timezone.utc)
        try:
            search_result = self.api_client.search_tokens(
                token["mint"], limit=100,
            )
            status, total, reason = _search_fee_result(
                search_result,
                token["mint"],
                minimum_fees_sol=PREMIGRATION_MIN_FEES_PAID_SOL,
            )
        except SolanaTrackerError as error:
            status, total, reason = (
                "pending", None, f"solana_tracker_search_error:{error}"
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
                attempt = _safe_attempt_count(row["search_attempt_count"]) + 1
                retry_at = (
                    None if status in {"passed", "rejected"}
                    else stage_retry_at(attempt)
                )
                connection.execute(
                    """UPDATE migration_enrichment_jobs
                    SET search_status=?,
                        search_attempt_count=search_attempt_count+1,
                        search_first_request_at=COALESCE(
                            search_first_request_at,?
                        ),
                        search_data_received_at=CASE WHEN ? IN
                            ('passed','rejected') THEN ? ELSE
                            search_data_received_at END,
                        search_next_attempt_at=?,search_fee_total=?,
                        search_last_error=?,updated_at=?
                    WHERE event_id=? AND search_status='pending'""",
                    (
                        "complete" if status == "passed" else status,
                        request_started_at.isoformat(),
                        status, received_at.isoformat(), retry_at, total,
                        None if status == "passed" else reason,
                        received_at.isoformat(), token["event_id"],
                    ),
                )
                if status == "rejected":
                    connection.execute(
                        """UPDATE migration_enrichment_jobs
                        SET fee_status='skipped_fee_minimum',
                            fee_next_attempt_at=NULL,
                            dex_status='skipped_fee_minimum',
                            dex_next_attempt_at=NULL,
                            holder_status=CASE WHEN holder_status='pending'
                                THEN 'skipped_eligibility' ELSE holder_status END,
                            holder_next_attempt_at=NULL,
                            holder_last_error=CASE WHEN holder_status='pending'
                                THEN 'premigration_total_fees_below_minimum'
                                ELSE holder_last_error END
                        WHERE event_id=?""",
                        (token["event_id"],),
                    )

            run_write_transaction(
                connection,
                "persist_premigration_search_result",
                persist_search_result,
                component="solana_tracker_collection",
            )
        finally:
            connection.close()
        LOGGER.info(
            "Pre-migration total-fees search mint=%s event_id=%s "
            "status=%s total_fees_sol=%s minimum=%s reason=%s",
            token["mint"], token["event_id"], status, total,
            PREMIGRATION_MIN_FEES_PAID_SOL, reason,
        )
        return 1

    def _request_token_info(self, tokens, now):
        tokens = [
            dict(token) if hasattr(token, "keys") else token
            for token in tokens
        ]
        # Enforce the API boundary here as well: no candidate, recovered
        # snapshot, or post-callout token may trigger a Solana Tracker request.
        tokens = [
            token for token in tokens
            if token.get("event_id") and token.get("migration_pending")
        ]
        # Keep one request in flight per collection tick. This lets newly
        # arrived PumpPortal migration events be handled promptly.
        tokens = tokens[:1]
        connection = self._connect_db()
        try:
            due = []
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
                            connection, {"mint": mint, "ts": now_text}
                        )
                        rug_status = rugcheck.get("status")
                        if rug_status != "PASS":
                            if rug_status != "FAIL":
                                LOGGER.info(
                                    "Solana Tracker migration requests deferred "
                                    "until RugCheck passes mint=%s event_id=%s "
                                    "reason=%s",
                                    mint, token.get("event_id"),
                                    rugcheck.get("reason", "rugcheck_not_passed"),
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
                    attempt_limit = (
                        None if token.get("migration_pending")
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
                    schedule = connection.execute(
                        """SELECT last_attempt_at,next_attempt_at
                        FROM solana_tracker_token_info_schedule WHERE mint=?""",
                        (mint,),
                    ).fetchone()
                    migration_at = token.get("migration_event_at")
                    migration_is_new = False
                    if migration_at is not None:
                        try:
                            migration_time = _utc_datetime(migration_at)
                            last_attempt = (
                                _utc_datetime(schedule[0])
                                if schedule is not None and schedule[0]
                                else None
                            )
                            migration_is_new = (
                                last_attempt is None or migration_time > last_attempt
                            )
                        except (TypeError, ValueError):
                            migration_is_new = False
                    # Outcome watches have their own per-mint schedule in
                    # callout_observation_watch_state. The shared token-info
                    # schedule belongs to migration/candidate enrichment and
                    # may still carry its 24-hour lease from the migration
                    # scan; applying it here silently starves outcome updates.
                    if (
                        not token.get("migration_pending")
                        and not token.get("callout_watch")
                        and schedule is not None
                        and _utc_datetime(schedule[1]) > now
                        and not migration_is_new
                    ):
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

            run_write_transaction(
                connection, "reserve_token_info_requests",
                reserve_token_info_requests,
                component="solana_tracker_collection",
            )
        finally:
            connection.close()

        # Dispatch in priority order. SolanaTrackerClient has a cross-process
        # throttle and per-request round-robin key selection; serial dispatch
        # prevents workers from reserving slots out of order and sending later
        # ordinary work ahead of a newly observed migration.
        results = []
        for token in due:
            request_started_at = datetime.now(timezone.utc).isoformat()
            if token.get("event_id"):
                connection = self._connect_db()
                try:
                    if (
                        token.get("fee_status") == "pending"
                        or token.get("dex_status") == "pending"
                    ):
                        record_stage_request(
                            connection, token["mint"], "fee", request_started_at,
                            event_id=token["event_id"],
                        )
                        # /tokens/{mint} is a single shared provider request
                        # for fee and pool discovery. Increment each pending
                        # stage exactly once, then start both enrichment tracks.
                        if (
                            token.get("dex_status") == "pending"
                        ):
                            record_stage_request(
                                connection, token["mint"], "dex", request_started_at,
                                event_id=token["event_id"],
                            )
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
                     market_stats, market_stats_status, market_stats_error,
                     stats_attempts) in results:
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
                    status = (
                        "deferred" if quota_deferred
                        else "failed" if error else "invalid_response"
                    )
                    error_text = str(error) if error else None
                    if quota_deferred:
                        # A local safety budget prevented the HTTP request.
                        # Keep the token eligible for the next monthly reset,
                        # but do not persist a fake provider observation or
                        # consume this mint's bounded provider-attempt budget.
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
                        LOGGER.warning(
                            "Solana Tracker request deferred by quota or key "
                            "availability without consuming provider attempts "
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
                        market_pair["_provider_response_received_at"] = observed_at
                        market_pair["_fdv_method"] = "price_usd_times_token_supply"
                    observation_cursor = connection.execute(
                        """INSERT INTO solana_tracker_token_info_observations
                        (mint,snapshot_id,observed_at,status,risk_fee_total,
                         risk_fees_json,authority_status,
                         authority_evidence_json,bundler_status,bundler_count,
                         bundler_total_balance,bundler_total_percentage,
                         risk_bundlers_json,token_profile_json,error,
                         market_stats_status,market_stats_json,market_stats_error)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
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
                        if market_pair is not None and market_stats_status in {
                            "success", "reused"
                        }:
                            connection.execute(
                                """UPDATE migration_enrichment_jobs
                                SET dex_status='complete',
                                    dex_pair_available_at=COALESCE(
                                        dex_pair_available_at,?
                                    ),dex_next_attempt_at=NULL,
                                    dex_last_error=NULL,updated_at=?
                                WHERE event_id=?""",
                                (observed_at, observed_at, token["event_id"]),
                            )
                        elif (
                            market_pair is not None
                            and market_stats_status == "skipped_preeligibility"
                        ):
                            connection.execute(
                                """UPDATE migration_enrichment_jobs
                                SET dex_status='skipped_ineligible',
                                    dex_pair_available_at=COALESCE(
                                        dex_pair_available_at,?
                                    ),dex_next_attempt_at=NULL,
                                    dex_last_error=?,updated_at=?
                                WHERE event_id=?""",
                                (
                                    observed_at, market_error_text, observed_at,
                                    token["event_id"],
                                ),
                            )
                        elif market_pair is not None:
                            connection.execute(
                                """UPDATE migration_enrichment_jobs
                                SET dex_status='pending',dex_next_attempt_at=?,
                                    dex_pair_available_at=COALESCE(
                                        dex_pair_available_at,?
                                    ),dex_last_error=?,updated_at=?
                                WHERE event_id=?""",
                                (
                                    (observed_time + timedelta(seconds=5)).isoformat(),
                                    observed_at, market_error_text, observed_at,
                                    token["event_id"],
                                ),
                            )
                        stats_complete = (
                            market_pair is not None
                            and market_stats_status in {"success", "reused"}
                        )
                        if stats_complete or market_stats_status == "skipped_preeligibility":
                            terminal_error = (
                                None if stats_complete else
                                market_error_text or
                                "Solana Tracker market data failed a required precheck."
                            )
                            connection.execute(
                                """UPDATE migration_enrichment_jobs
                                SET dex_status=?,dex_pair_available_at=
                                    CASE WHEN ?='complete'
                                      THEN COALESCE(dex_pair_available_at,?)
                                      ELSE dex_pair_available_at END,
                                    dex_next_attempt_at=NULL,dex_last_error=?,
                                    updated_at=? WHERE event_id=?""",
                                (
                                    "complete" if stats_complete else "skipped_ineligible",
                                    "complete" if stats_complete else "skipped_ineligible",
                                    observed_at,
                                    terminal_error,
                                    observed_at,
                                    token["event_id"],
                                ),
                            )
                        else:
                            connection.execute(
                                """UPDATE migration_enrichment_jobs
                                SET dex_status='pending',dex_next_attempt_at=?,
                                    dex_last_error=?,updated_at=?
                                WHERE event_id=?""",
                                (
                                    stage_retry_at(dex_attempt_number),
                                    market_error_text or
                                    "Solana Tracker exact migration market data is not complete.",
                                    observed_at,
                                    token["event_id"],
                                ),
                            )
                        if market_pair is not None and market_stats_status in {
                            "success", "reused"
                        }:
                            connection.execute(
                                """UPDATE migration_enrichment_jobs
                                SET dex_status='complete',
                                    dex_pair_available_at=COALESCE(
                                        dex_pair_available_at,?
                                    ),dex_next_attempt_at=NULL,
                                    dex_last_error=NULL,updated_at=?
                                WHERE event_id=?""",
                                (observed_at, observed_at, token["event_id"]),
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
                    # Migration/candidate data gets one provider attempt.
                    # Callout-watch samples are scheduled hourly for outcome
                    # coverage only.
                    next_attempt = (
                        observed_time + timedelta(
                            seconds=_callout_watch_interval_seconds(
                                token.get("watch_started_at"), observed_time
                            )
                        )
                        if token.get("callout_watch")
                        else datetime.fromisoformat(TOKEN_INFO_TERMINAL_SCHEDULE_AT)
                    )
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

    def _request_premigration_token_info(self, tokens, now):
        from app.callouts import (
            _premigration_rug_gate,
            _premigration_token_age_gate,
        )

        token = None
        for candidate in tokens:
            if not candidate.get("premigration_pending"):
                continue
            gate_connection = self._connect_db()
            try:
                gate_snapshot = {
                    "mint": candidate["mint"],
                    "ts": now.isoformat(),
                }
                rug_gate = _premigration_rug_gate(
                    gate_connection, gate_snapshot
                )
                age_gate = _premigration_token_age_gate(
                    gate_connection, gate_snapshot
                )
            finally:
                gate_connection.close()
            if (
                rug_gate.get("status") == "PASS"
                and age_gate.get("status") == "PASS"
            ):
                token = candidate
                break

            reason = (
                rug_gate.get("reason")
                or rug_gate.get("single_cluster_concentration_gate", {}).get(
                    "reason"
                )
                or age_gate.get("reason")
                or "premigration_evidence_not_ready"
            )
            reason = (
                f"premigration_token_info_eligibility:"
                f"{reason}"
            )
            self._terminalize_premigration_job(
                candidate["event_id"], reason, now
            )
            LOGGER.info(
                "Pre-migration candidate discarded before token-info "
                "mint=%s event_id=%s reason=%s",
                candidate["mint"], candidate["event_id"], reason,
            )

        if token is None:
            return 0, 0

        request_started_at = datetime.now(timezone.utc)
        try:
            payload = self.api_client.get_token_info(token["mint"])
        except SolanaTrackerError as error:
            payload = None
            request_error = str(error)
        else:
            request_error = None
        observed_at = datetime.now(timezone.utc)
        terminal_status = None
        exact_token = (
            payload.get("token")
            if isinstance(payload, dict) else None
        )
        if request_error is None and (
            not isinstance(exact_token, dict)
            or exact_token.get("mint") != token["mint"]
        ):
            request_error = request_error or (
                "Solana Tracker token-info token mint was missing or "
                "did not match the requested mint."
            )
            terminal_status = "rejected"
        market_pair = (
            _solana_tracker_market_pair(payload, token["mint"], None, {})
            if request_error is None else None
        )
        if request_error is None and market_pair is None:
            request_error = (
                "Solana Tracker token-info response did not contain a "
                "normalizable exact-mint pool."
            )
            terminal_status = "rejected"

        risk = payload.get("risk") if isinstance(payload, dict) else None
        risk = risk if isinstance(risk, dict) else {}
        fees = risk.get("fees")
        fee_total = _finite_number(
            fees.get("total") if isinstance(fees, dict) else None
        )
        token_profile = _token_profile_metadata(payload, token["mint"])
        authority_evidence = _token_authority_evidence(payload, token["mint"])
        if request_error is None and (
            fee_total is None or fee_total < 1
        ):
            request_error = (
                "Solana Tracker token-info risk.fees.total was missing "
                "or below the pre-migration profile minimum of 1 SOL."
            )
            terminal_status = "rejected"
        if request_error is None and not token_profile.get("social_links"):
            request_error = (
                "Solana Tracker exact-mint token profile has no social "
                "links required by the pre-migration profile."
            )
            terminal_status = "rejected"

        market_cap = (
            _finite_number(market_pair.get("marketCap"))
            if market_pair is not None else None
        )
        liquidity = (
            _finite_number(market_pair.get("liquidity", {}).get("usd"))
            if market_pair is not None
            and isinstance(market_pair.get("liquidity"), dict) else None
        )
        if request_error is None and (
            market_cap is None or liquidity is None
        ):
            request_error = (
                "Solana Tracker token-info did not provide exact-mint "
                "market cap and liquidity."
            )
            terminal_status = "rejected"
        if request_error is None and market_cap < 8_000:
            request_error = "market_cap_below_8000_usd"
            terminal_status = "rejected"
        elif request_error is None and liquidity < 9_000:
            request_error = "liquidity_below_9000_usd"
            terminal_status = "rejected"

        stats = None
        stats_error = None
        if request_error is None and market_pair is not None:
            try:
                stats = self.api_client.get_pool_stats(
                    token["mint"], market_pair["pairAddress"]
                )
            except SolanaTrackerError as error:
                stats_error = str(error)
                request_error = f"Solana Tracker pool stats request failed: {error}"
            else:
                if not isinstance(stats, dict):
                    stats_error = "Solana Tracker pool stats response was invalid."
                    request_error = stats_error
                else:
                    market_pair = _solana_tracker_market_pair(
                        payload, token["mint"], None, stats
                    )

        connection = self._connect_db()
        try:
            def persist_result():
                connection.execute(
                    """UPDATE migration_enrichment_jobs
                    SET fee_attempt_count=fee_attempt_count+1,
                        fee_first_request_at=COALESCE(fee_first_request_at,?),
                        fee_data_received_at=CASE WHEN ? IS NULL THEN ?
                            ELSE fee_data_received_at END,
                        fee_status=?,fee_next_attempt_at=?,fee_last_error=?,
                        dex_attempt_count=dex_attempt_count+1,
                        dex_first_request_at=COALESCE(dex_first_request_at,?),
                        dex_pair_available_at=CASE WHEN ? IS NULL THEN ?
                            ELSE dex_pair_available_at END,
                        dex_status=?,dex_next_attempt_at=?,dex_last_error=?,
                        market_provider='solana_tracker',
                        market_pool_id=COALESCE(?,market_pool_id),
                        updated_at=?
                    WHERE event_id=?""",
                    (
                        request_started_at.isoformat(),
                        request_error, observed_at.isoformat(),
                        "complete" if request_error is None else
                        terminal_status or "pending",
                        None if request_error is None or terminal_status
                        else (observed_at + timedelta(seconds=RUGCHECK_RECHECK_SECONDS))
                        .isoformat(),
                        request_error,
                        request_started_at.isoformat(),
                        request_error, observed_at.isoformat(),
                        "complete" if request_error is None else
                        terminal_status or "pending",
                        None if request_error is None or terminal_status
                        else (observed_at + timedelta(seconds=RUGCHECK_RECHECK_SECONDS))
                        .isoformat(),
                        request_error,
                        market_pair.get("pairAddress")
                        if market_pair is not None else None,
                        observed_at.isoformat(), token["event_id"],
                    ),
                )
                if request_error is not None or market_pair is None:
                    if terminal_status == "rejected":
                        return None
                    return None

                market_pair["_provider_stats_status"] = "success"
                market_pair["_provider_response_received_at"] = (
                    observed_at.isoformat()
                )
                market_pair["_fdv_method"] = "price_usd_times_token_supply"
                risk_bundlers = risk.get("bundlers")
                bundler_count = (
                    risk_bundlers.get("count")
                    if isinstance(risk_bundlers, dict) else None
                )
                bundler_balance = (
                    _finite_number(risk_bundlers.get("totalBalance"))
                    if isinstance(risk_bundlers, dict) else None
                )
                bundler_percentage = (
                    _finite_number(risk_bundlers.get("totalPercentage"))
                    if isinstance(risk_bundlers, dict) else None
                )
                observation_cursor = connection.execute(
                    """INSERT INTO solana_tracker_token_info_observations
                    (mint,observed_at,status,risk_fee_total,risk_fees_json,
                     authority_status,authority_evidence_json,bundler_count,
                     bundler_total_balance,bundler_total_percentage,
                     risk_bundlers_json,token_profile_json,market_stats_status,
                     market_stats_json,market_stats_error,error)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL)""",
                    (
                        token["mint"], observed_at.isoformat(), "success",
                        fee_total, _json(fees) if isinstance(fees, dict) else None,
                        authority_evidence.get("status", "unknown"),
                        _json(authority_evidence), bundler_count,
                        bundler_balance, bundler_percentage,
                        _json(risk_bundlers)
                        if isinstance(risk_bundlers, dict) else None,
                        _json(token_profile), "success", _json(stats),
                        stats_error,
                    ),
                )
                from app.collector import load_market_feature_config, write_snapshot

                provider_pool = _solana_tracker_pool(
                    payload, token["mint"], None
                )
                snapshot_id, _pair_address, _has_liquidity = write_snapshot(
                    connection,
                    token["mint"],
                    observed_at.isoformat(),
                    [market_pair],
                    load_market_feature_config(),
                    source_details={
                        "provider": "solana_tracker",
                        "market_stats_status": "success",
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
                    """UPDATE solana_tracker_token_info_observations
                    SET snapshot_id=? WHERE id=?""",
                    (snapshot_id, observation_cursor.lastrowid),
                )
                creation = connection.execute(
                    """SELECT event_id,mint,received_at,event_json
                    FROM pumpportal_token_creation_event_inbox
                    WHERE event_id=? AND mint=?
                      AND processing_status='candidate_saved'""",
                    (token["creation_event_id"], token["mint"]),
                ).fetchone()
                if creation is None:
                    raise RuntimeError(
                        "Pre-migration token creation evidence disappeared "
                        "before snapshot association."
                    )
                evidence = {
                    "pumpportal_token_creation_event": True,
                    "event_id": token["event_id"],
                    "received_at": creation["received_at"],
                    "event": json.loads(creation["event_json"]),
                }
                connection.execute(
                    """INSERT OR REPLACE INTO token_lifecycle_observations
                    (snapshot_id,mint,launchpad,status,observed_at,source,
                     evidence_json)
                    VALUES (?,?,'pump.fun','PRE_MIGRATION_CONFIRMED',?,
                            'pumpportal',?)""",
                    (
                        snapshot_id,
                        token["mint"],
                        creation["received_at"],
                        _json(evidence),
                    ),
                )
                enqueue_latest_callout_recheck(
                    connection,
                    token["mint"],
                    observed_at.isoformat(),
                    reason="solana_tracker_premigration_market_data",
                )
                return snapshot_id

            snapshot_id, _ = run_write_transaction(
                connection,
                "persist_premigration_token_info",
                persist_result,
                component="solana_tracker_collection",
            )
        finally:
            connection.close()
        if terminal_status == "rejected":
            self._terminalize_premigration_job(
                token["event_id"],
                f"premigration_eligibility:{request_error}",
                observed_at,
            )
        if request_error is not None:
            LOGGER.info(
                "Pre-migration token-info deferred or rejected mint=%s "
                "event_id=%s reason=%s",
                token["mint"], token["event_id"], request_error,
            )
            return 1, 0
        LOGGER.info(
            "Pre-migration Solana Tracker snapshot stored mint=%s "
            "event_id=%s snapshot_id=%s",
            token["mint"], token["event_id"], snapshot_id,
        )
        return 0, 1

    def collect_once(self, *, now=None):
        now = now or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        now = now.astimezone(timezone.utc)
        terminalized = self._expire_premigration_jobs(now)
        if terminalized:
            LOGGER.info(
                "Closed stale or migrated pre-migration jobs count=%s",
                terminalized,
            )
        restored = self._restore_verified_premigration_jobs(now)
        if restored:
            LOGGER.info(
                "Reopened pre-migration jobs after late verified "
                "creation-time evidence count=%s",
                restored,
            )
        # PumpPortal is Hunter's configured discovery source. Do not spend a
        # second Solana Tracker request scanning its independent latest-token
        # feed; enrich only PumpPortal candidates and recorded migrations.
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
        connection = self._connect_db()
        try:
            premigration_tokens = self._eligible_premigration_tokens(
                connection, now
            )
        finally:
            connection.close()
        counts = {
            "eligible_tokens": len(tokens),
            "premigration_eligible_tokens": len(premigration_tokens),
            "discovery_requests": discovery["requests"],
            "discovery_status": discovery["status"],
            "discovery_records": discovery["records_returned"],
            "discovery_candidates_added": discovery["candidates_added"],
            "token_info_requests": 0,
            "token_info_failures": 0,
            "search_requests": 0,
            "premigration_search_requests": 0,
            "premigration_token_info_requests": 0,
            "premigration_token_info_failures": 0,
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
        counts["premigration_search_requests"] = (
            self._request_premigration_search(premigration_tokens, now)
        )
        if counts["premigration_search_requests"]:
            connection = self._connect_db()
            try:
                premigration_tokens = self._eligible_premigration_tokens(
                    connection, now
                )
            finally:
                connection.close()
        premigration_tokens = [
            token for token in premigration_tokens
            if token.get("search_status") == "complete"
            and token.get("premigration_pending")
        ]
        premigration_failures, premigration_requested = (
            self._request_premigration_token_info(
                premigration_tokens, now
            )
        )
        counts["premigration_token_info_requests"] = premigration_requested
        counts["premigration_token_info_failures"] = premigration_failures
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
