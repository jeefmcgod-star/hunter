import asyncio
import csv
import io
import ipaddress
import json
import logging
import math
import os
import re
import sqlite3
import socket
import sys
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from urllib.parse import urlparse

import aiohttp
import discord
from discord import app_commands
from discord.ext import commands
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env", override=False)

from app.db import DB_PATH
from app.runtime_lock import (
    already_running_exit_code,
    ProcessAlreadyRunningError,
    ProcessLock,
    record_runtime_process,
    runtime_lock_path,
)
from app.callouts import (
    callout_digest,
    get_queued_callouts,
    get_queued_test_only_callouts,
    get_pending_callout_outcome_updates,
    get_pending_callout_access_mentions,
    get_pending_test_only_callout_access_mentions,
    get_pending_callout_thesis_message_updates,
    initialize_callouts,
    mark_callout_delivery_error,
    mark_callout_outcome_message_updated,
    mark_callout_thesis_message_updated,
    mark_callout_render_failed,
    mark_callout_sending,
    mark_callout_sent,
    mark_test_only_callout_delivery_error,
    mark_test_only_callout_render_failed,
    mark_test_only_callout_sending,
    mark_test_only_callout_sent,
    mark_callout_access_mention_sending,
    mark_callout_access_mention_result,
    mark_test_only_callout_access_mention_sending,
    mark_test_only_callout_access_mention_result,
    process_next_callout_thesis_job,
    scan_new_snapshots,
)
from app.thesis import build_candidate_thesis, hide_thesis_provider_names
from app.callout_price_changes import (
    get_pending_callout_price_change_message_updates,
    mark_callout_price_change_message_updated,
    process_next_callout_price_change_job,
)

BASE58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
logger = logging.getLogger("hunter.discord")
CALLOUT_CHANNEL_ID = None
TEST_ONLY_CALLOUT_CHANNEL_ID = None
# Migration evidence is persisted by the collector in the shared database.
# Poll promptly so the callout worker re-evaluates that durable recheck without
# waiting for the next long-interval snapshot sweep.
try:
    CALLOUT_SCAN_SECONDS = max(
        1.0, float(os.getenv("HUNTER_CALLOUT_SCAN_SECONDS", "1"))
    )
except ValueError:
    CALLOUT_SCAN_SECONDS = 1.0
    logger.warning("Invalid HUNTER_CALLOUT_SCAN_SECONDS; using 1 second.")
# Keep queued callout delivery responsive after eligibility completes.
CALLOUT_DISPATCH_SECONDS = 1
CALLOUT_CHANNEL_ACCESS_RETRY_SECONDS = 60
SYSTEM_DNS_TIMEOUT_SECONDS = 1.5
DOH_PROVIDERS = (
    {
        "name": "cloudflare",
        "ip": "1.1.1.1",
        "host": "cloudflare-dns.com",
        "path": "/dns-query",
        "accept": "application/dns-json",
    },
    {
        "name": "google",
        "ip": "8.8.8.8",
        "host": "dns.google",
        "path": "/resolve",
        "accept": "application/dns-json",
    },
)


class DiscordFallbackResolver(aiohttp.abc.AbstractResolver):
    """Try system DNS first, then DNS-over-HTTPS over outbound port 443."""

    def __init__(self, *, system_resolver=None, doh_session_factory=None):
        self.system_resolver = system_resolver or aiohttp.ThreadedResolver()
        self.doh_session_factory = doh_session_factory or aiohttp.ClientSession

    async def resolve(self, host, port=0, family=0):
        try:
            return await asyncio.wait_for(
                self.system_resolver.resolve(host, port, family),
                timeout=SYSTEM_DNS_TIMEOUT_SECONDS,
            )
        except (OSError, asyncio.TimeoutError) as system_error:
            logger.warning(
                "System DNS failed for Discord host=%s after %.1fs; "
                "trying DNS-over-HTTPS fallback error_type=%s error=%s",
                host,
                SYSTEM_DNS_TIMEOUT_SECONDS,
                type(system_error).__name__,
                system_error,
            )
            return await self._resolve_over_doh(host, port, family)

    async def _resolve_over_doh(self, host, port, family):
        if family in (0, socket.AF_UNSPEC):
            query_types = (("A", socket.AF_INET), ("AAAA", socket.AF_INET6))
        elif family == socket.AF_INET6:
            query_types = (("AAAA", socket.AF_INET6),)
        else:
            query_types = (("A", socket.AF_INET),)

        failures = []
        timeout = aiohttp.ClientTimeout(total=4, connect=2)
        connector = aiohttp.TCPConnector(force_close=True)
        async with self.doh_session_factory(
            connector=connector, timeout=timeout
        ) as session:
            for provider in DOH_PROVIDERS:
                addresses = []
                provider_errors = []
                for query_type, address_family in query_types:
                    try:
                        async with session.get(
                            f"https://{provider['ip']}{provider['path']}",
                            params={"name": host, "type": query_type},
                            headers={
                                "accept": provider["accept"],
                                "host": provider["host"],
                            },
                            server_hostname=provider["host"],
                            allow_redirects=False,
                        ) as response:
                            if response.status != 200:
                                raise OSError(f"DoH HTTP {response.status}")
                            payload = await response.json(content_type=None)
                        if payload.get("Status") != 0:
                            raise OSError(
                                f"DoH DNS status {payload.get('Status')}"
                            )
                        for answer in payload.get("Answer", []):
                            if answer.get("type") not in (1, 28):
                                continue
                            try:
                                address = ipaddress.ip_address(answer.get("data"))
                            except (TypeError, ValueError):
                                continue
                            if (
                                address.version == 4
                                and address_family == socket.AF_INET
                            ) or (
                                address.version == 6
                                and address_family == socket.AF_INET6
                            ):
                                addresses.append({
                                    "hostname": host,
                                    "host": str(address),
                                    "port": port,
                                    "family": address_family,
                                    "proto": socket.IPPROTO_TCP,
                                    "flags": socket.AI_NUMERICHOST,
                                })
                    except (aiohttp.ClientError, OSError, ValueError) as error:
                        provider_errors.append(error)
                if addresses:
                    logger.warning(
                        "Discord DNS fallback resolved host=%s provider=%s "
                        "address_count=%s",
                        host,
                        provider["name"],
                        len(addresses),
                    )
                    return addresses
                failures.extend(provider_errors)

        last_error = failures[-1] if failures else OSError(
            "DoH providers returned no usable addresses"
        )
        logger.error(
            "All Discord DNS-over-HTTPS providers failed host=%s "
            "provider_errors=%s",
            host,
            "; ".join(
                f"{type(error).__name__}: {error}" for error in failures
            ) or "no address records",
        )
        raise OSError(
            f"DNS resolution failed for {host} via system DNS and DoH."
        ) from last_error

    async def close(self):
        await self.system_resolver.close()


def _configure_logging():
    log_directory = ROOT / "logs"
    log_directory.mkdir(parents=True, exist_ok=True)
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            handlers=[
                logging.StreamHandler(),
                RotatingFileHandler(
                    log_directory / "discord_runtime.log",
                    maxBytes=5 * 1024 * 1024,
                    backupCount=3,
                    encoding="utf-8",
                ),
            ],
        )


def _display(value, unit=""):
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, (int, float)):
        if unit == "USD":
            return f"${value:,.2f}"
        return f"{value:.4g}{unit}"
    if isinstance(value, str):
        return value
    return "Unavailable"


def _provider_price_change_text(metrics, window):
    return _display(metrics.get(f"price_change_{window}_pct"), "%")


def _authority_summary(security):
    evidence = security.get("authority_evidence")
    fields = evidence.get("fields", {}) if isinstance(evidence, dict) else {}
    parts = []
    for field, label in (
        ("mint_authority", "mint"),
        ("freeze_authority", "freeze"),
    ):
        item = fields.get(field, {})
        status = item.get("status")
        if (
            status in {"present", "absent"}
            and item.get("current_status") == status
            and item.get("freshness_status") == "fresh"
        ):
            claim = item.get("direct_claim")
            slot = claim.get("slot") if isinstance(claim, dict) else None
            observed = claim.get("observed_at") if isinstance(claim, dict) else None
            display_status = "disabled" if status == "absent" else "active"
            parts.append(
                f"{label} authority: {display_status} (direct on-chain, "
                f"slot {_display(slot)}, {_display(observed)})"
            )
        elif status == "conflicting":
            parts.append(f"{label} authority: unknown (conflicting claims)")
        elif status in {"present", "absent"}:
            display_status = "disabled" if status == "absent" else "active"
            parts.append(
                f"{label} authority: unknown (last direct claim {display_status}; "
                f"{item.get('freshness_status', 'freshness unknown')})"
            )
        else:
            provider = item.get("rugcheck_claim")
            provider_status = (
                provider.get("status") if isinstance(provider, dict) else None
            )
            provider_freshness = item.get(
                "provider_freshness_status", "freshness unknown"
            )
            if provider_status == "provider_reported_present":
                parts.append(
                    f"{label} authority: unknown (RugCheck reports active "
                    f"{provider_freshness}; unverified)"
                )
            elif provider_status == "provider_reported_absent":
                parts.append(
                    f"{label} authority: unknown (RugCheck reports disabled, "
                    f"{provider_freshness}; unverified)"
                )
            else:
                tracker = evidence.get("solana_tracker") if isinstance(evidence, dict) else None
                tracker_fields = tracker.get("fields", {}) if isinstance(tracker, dict) else {}
                tracker_claim = tracker_fields.get(field, {})
                tracker_status = tracker_claim.get("status")
                if tracker_status in {"present", "absent"}:
                    reported = "disabled" if tracker_status == "absent" else "active"
                    parts.append(
                        f"{label} authority: unknown (Solana Tracker reports "
                        f"{reported}; unverified)"
                    )
                else:
                    parts.append(f"{label} authority: unknown")
    return "; ".join(parts) if parts else "unknown"


def _callout_config(callout):
    try:
        config = json.loads(callout.get("outcome_config_json") or "{}")
    except json.JSONDecodeError:
        return {}
    return config if isinstance(config, dict) else {}


def _callout_window_minutes(callout, key, default):
    value = _callout_config(callout).get(key)
    if (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value > 0
    ):
        return value
    return default


def _window_text(minutes):
    if minutes % 60 == 0:
        hours = int(minutes // 60)
        return f"{hours} hour" if hours == 1 else f"{hours} hours"
    return f"{minutes:g} minutes"


def _window_adjective(minutes):
    if minutes % 60 == 0:
        hours = int(minutes // 60)
        return f"{hours}-hour"
    return f"{minutes:g}-minute"


def _outcome_rule_id(callout):
    return _callout_config(callout).get("rule_id")


def _callout_outcome_text(callout):
    status = callout.get("outcome_status", "not_tracked")
    window_minutes = _callout_window_minutes(
        callout, "window_minutes", 120
    )
    window = _window_text(window_minutes)
    window_adjective = _window_adjective(window_minutes)
    outcome_rule = _outcome_rule_id(callout)
    basis = "market-cap" if outcome_rule == "market_cap_1_2x_within_24h_v2" else "price"
    if status == "pending":
        return (
            f"Result pending: waiting for the complete {window_adjective} "
            "observation "
            "window."
        )
    if status == "not_tracked":
        return "Outcome tracking is disabled for callouts."
    if status == "insufficient_coverage":
        return (
            "Unscorable: the required market-observation coverage was "
            "incomplete. Excluded from win-rate denominator."
        )
    result = status.upper()
    result_detail = {
        "WIN": f"sampled {basis} reached 1.2x callout {basis} within {window}",
        "LOSS": f"sampled {basis} did not reach 1.2x within {window}",
        "TIMEOUT": "legacy timeout outcome",
    }.get(result, "result unavailable")
    return_label = (
        f"Observed peak return over {window}"
        if outcome_rule == "market_cap_1_2x_within_24h_v2"
        else f"Sampled {window} return"
    )
    return (
        f"Result: {result} ({result_detail}). {return_label}: "
        f"{_display(callout.get('outcome_return_pct'), '%')}. "
        "Market observations do not represent executable fills or realized "
        "profit."
    )


def _callout_outcome_rule_text(callout):
    config = _callout_config(callout)
    if not config:
        return "Outcome rule: unavailable."
    values = (config.get("target_multiple"), config.get("window_minutes"))
    if not all(
        isinstance(value, (int, float)) and not isinstance(value, bool)
        for value in values
    ):
        return "Outcome rule: unavailable."
    target_multiple, window_minutes = values
    outcome_rule = config.get("rule_id")
    basis = (
        "market cap"
        if outcome_rule == "market_cap_1_2x_within_24h_v2"
        else "price"
    )
    return (
        f"Win rule: sampled {basis} reaches {target_multiple:g}x callout "
        f"{basis} within {_window_text(window_minutes)}; no slippage or "
        "stop threshold."
    )


def _callout_confidence_text(callout):
    try:
        assessment = json.loads(callout.get("assessment_json") or "{}")
    except json.JSONDecodeError:
        assessment = {}
    if not isinstance(assessment, dict):
        assessment = {}
    thesis = assessment.get("groq_post_callout_thesis", {})
    thesis = thesis if isinstance(thesis, dict) else {}
    analysis = thesis.get("analysis", {})
    analysis = analysis if isinstance(analysis, dict) else {}
    confidence = analysis.get("confidence", {})
    confidence = confidence if isinstance(confidence, dict) else {}
    level = confidence.get("level")
    if isinstance(level, str):
        normalized = level.strip().upper().replace("MODERATE", "MEDIUM")
        if normalized in {"HIGH", "MEDIUM", "LOW"}:
            return normalized
    return "PENDING"


def _callout_report_csv(records):
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(
        (
            "callout_time_utc",
            "token_ca_mint",
            "callout_market_cap_usd",
            "qualitative_confidence",
            "outcome_status",
            "24h_outcome_return_pct",
            "outcome_resolved_at_utc",
        )
    )
    for record in records:
        try:
            assessment = json.loads(record.get("assessment_json") or "{}")
        except json.JSONDecodeError:
            assessment = {}
        directional = (
            assessment.get("directional_confidence", {})
            if isinstance(assessment, dict)
            else {}
        )
        label = (
            directional.get("label")
            if isinstance(directional, dict)
            else None
        )
        writer.writerow(
            (
                record.get("callout_ts"),
                record.get("mint"),
                record.get("entry_mcap"),
                label or "unavailable",
                record.get("outcome_status"),
                record.get("outcome_return_pct"),
                record.get("outcome_resolved_ts"),
            )
        )
    return output.getvalue()


_TEK_UTILITY_CALL_PATTERN = re.compile(
    r"\b(?:tek|tech(?:nical|nology|nologies)?|utility|dexs?|"
    r"launch\s*pads?|launchpads?|exchanges?|cexs?|"
    r"compute(?:r|d|s|ing|ational)?|gpu|h100|"
    r"inference|software|developer|api|ai|robotics|automation|"
    r"semiconductor|chip|agentic)\b"
    r"|\b(?:decentralized|decentralised) exchange\b"
    r"|\bmachine learning\b|\bartificial intelligence\b"
    r"|\bcloud computing\b|\bdata center\b|\bdata centre\b"
    r"|\btrading platform\b|\border book\b|\baggregator\b|\bamm\b"
    r"|\blaunch(?:ing|ed)?\s+(?:a\s+)?"
    r"(?:launch\s*pad|launchpad|exchange|dex|cex)\b",
    re.IGNORECASE,
)
_TEK_SOCIAL_HANDLE_PATTERN = re.compile(
    r"exchanges?|launch\s*pads?|launchpads?|cexs?|(?<!in)dexs?",
    re.IGNORECASE,
)
_TEK_COIN_MINT_OVERRIDES = frozenset({
    "7au7hZMSaKbdzqV3tTLMe9tLbED1GCpxdDrR9cbpump",
})


def _split_compound_words(value):
    value = re.sub(r"([a-z0-9])([A-Z])", r"\1 \2", value)
    return re.sub(r"([A-Z])([A-Z][a-z])", r"\1 \2", value)


def _is_tek_or_utility_coin(
    mint, token_name, token_symbol, profile, assessment,
):
    if mint in _TEK_COIN_MINT_OVERRIDES:
        return True
    identity_parts = [token_name, token_symbol]
    social_handles = []
    for source in (profile, assessment):
        if not isinstance(source, dict):
            continue
        for field in (
            "description", "category", "token_category", "token_type",
            "project_type", "use_case", "utility", "narrative_category",
            "narrative_summary",
        ):
            value = source.get(field)
            if isinstance(value, str):
                identity_parts.append(value)
            elif isinstance(value, list):
                identity_parts.extend(
                    item for item in value if isinstance(item, str)
                )
        social_links = source.get("social_links")
        if isinstance(social_links, list):
            for item in social_links:
                if not isinstance(item, dict):
                    continue
                for key in ("url", "handle", "username", "screen_name"):
                    value = item.get(key)
                    if isinstance(value, str):
                        social_handles.append(value)
                        if key == "url":
                            try:
                                social_handles.extend(
                                    part for part in urlparse(value).path.split("/")
                                    if part
                                )
                            except ValueError:
                                pass

    # Social analysis and post-callout thesis objects keep account handles at
    # varying nesting levels. Inspect only fields explicitly named as handles.
    def collect_handles(value):
        if isinstance(value, dict):
            for key, child in value.items():
                if (
                    key.casefold() in {
                        "handle", "username", "screen_name", "user_name",
                    }
                    and isinstance(child, str)
                ):
                    social_handles.append(child)
                collect_handles(child)
        elif isinstance(value, list):
            for child in value:
                collect_handles(child)

    collect_handles(assessment)
    narrative = assessment.get("narrative_analysis")
    if isinstance(narrative, dict):
        for field in ("narrative_category", "narrative_summary"):
            value = narrative.get(field)
            if isinstance(value, str):
                identity_parts.append(value)
    thesis = assessment.get("groq_post_callout_thesis")
    if isinstance(thesis, dict):
        thesis_analysis = thesis.get("analysis")
        if isinstance(thesis_analysis, dict):
            core_thesis = thesis_analysis.get("core_thesis")
            if isinstance(core_thesis, dict):
                value = core_thesis.get("text")
                if isinstance(value, str):
                    identity_parts.append(value)
            positive_points = thesis_analysis.get("positive_points")
            if isinstance(positive_points, list):
                identity_parts.extend(
                    item["text"] for item in positive_points
                    if isinstance(item, dict)
                    and isinstance(item.get("text"), str)
                )
    return any(
        _TEK_UTILITY_CALL_PATTERN.search(_split_compound_words(value))
        for value in identity_parts
        if isinstance(value, str) and value
    ) or any(
        _TEK_SOCIAL_HANDLE_PATTERN.search(
            _split_compound_words(value).casefold()
        )
        for value in social_handles if value
    )


def _callout_embed(callout):
    features = json.loads(callout.get("decision_features_json") or "{}")
    assessment = json.loads(callout.get("assessment_json") or "{}")
    if not isinstance(features, dict):
        features = {}
    if not isinstance(assessment, dict):
        assessment = {}
    metrics = features.get("metrics", {})
    profile = features.get("token_profile", {})
    snapshot = features.get("snapshot", {})
    metrics = metrics if isinstance(metrics, dict) else {}
    profile = profile if isinstance(profile, dict) else {}
    snapshot = snapshot if isinstance(snapshot, dict) else {}
    mint = callout.get("mint", "Unavailable")
    token_name = (
        assessment.get("token_name")
        or profile.get("name")
    )
    token_symbol = (
        assessment.get("token_symbol")
        or profile.get("symbol")
    )
    metric_set = assessment.get("metric_set", "MAIN")
    metric_set = metric_set if metric_set in {"MAIN", "TEST ONLY"} else "MAIN"
    target_side = snapshot.get("target_token_side")
    is_verified_target_pair = (
        snapshot.get("pairing_status") == "verified_exact_mint"
        and snapshot.get("target_token_mint") == mint
    )
    if is_verified_target_pair:
        name_field, symbol_field = (
            ("base_token_name", "base_token_symbol")
            if target_side == "base"
            else ("quote_token_name", "quote_token_symbol")
        )
        token_name = token_name or snapshot.get(name_field)
        token_symbol = token_symbol or snapshot.get(symbol_field)
    if isinstance(token_name, str):
        token_name = token_name.strip() or None
        if token_name and token_name.casefold() in {"unknown token", "unknown"}:
            token_name = None
    if isinstance(token_symbol, str):
        token_symbol = token_symbol.strip().lstrip("$") or None
    if token_name and token_symbol and token_symbol.casefold() != token_name.casefold():
        token_title = f"{token_name} (${token_symbol})"
    elif token_name:
        token_title = token_name
    elif token_symbol:
        token_title = f"${token_symbol}"
    else:
        token_title = f"Token {mint[:8]}" if isinstance(mint, str) else "Token"

    is_tek_coin = _is_tek_or_utility_coin(
        mint, token_name, token_symbol, profile, assessment
    )

    dexscreener_url = f"https://dexscreener.com/solana/{mint}"
    token_heading = (
        f"[{token_title}]({dexscreener_url})" if is_tek_coin else token_title
    )
    embed = discord.Embed(
        title=token_title[:256],
        description=(
            f"**{token_heading}**\n**Mint:** `{mint}`"
            if is_tek_coin else f"**Mint:** `{mint}`"
        ),
        url=None if is_tek_coin else dexscreener_url,
        color=0xE67E22 if metric_set == "TEST ONLY" else 0x4169E1,
    )
    image_url = profile.get("image_url")
    if isinstance(image_url, str) and image_url.startswith("https://"):
        embed.set_image(url=image_url)
    thesis = assessment.get("groq_post_callout_thesis")
    thesis_generated = (
        isinstance(thesis, dict) and thesis.get("status") == "generated"
    )
    analysis = thesis.get("analysis", {}) if thesis_generated else {}
    thesis_confidence = analysis.get("confidence", {})
    if isinstance(thesis_confidence, dict) and thesis_confidence.get("level"):
        confidence_level = str(thesis_confidence["level"]).strip().upper()
        if confidence_level == "MODERATE":
            confidence_level = "MEDIUM"
        confidence_text = (
            confidence_level
            if confidence_level in {"HIGH", "MEDIUM", "LOW"}
            else "PENDING"
        )
    else:
        confidence_text = _callout_confidence_text(callout)
    if is_tek_coin:
        confidence_text = "LOW CONFIDENCE / HIGH RISK"
    embed.add_field(name="Confidence", value=confidence_text[:1024], inline=False)

    if thesis_generated:
        positive_points = analysis.get("positive_points")
        thesis_social = thesis.get("social_evidence", {})
        thesis_social = thesis_social if isinstance(thesis_social, dict) else {}
        social_posts = thesis_social.get("posts")
        has_social_posts = isinstance(social_posts, list) and bool(social_posts)
        if isinstance(positive_points, list) and positive_points:
            point_texts = [
                str(item["text"]).strip()
                for item in positive_points[:3]
                if (
                    isinstance(item, dict)
                    and isinstance(item.get("text"), str)
                    and item["text"].strip()
                    and "no usable token-specific social evidence"
                    not in item["text"].casefold()
                )
            ]
            if point_texts:
                heading = "Social read" if has_social_posts else "Token context"
                thesis_text = (
                    f"**{heading}**\n"
                    + "\n".join(f"> {text}" for text in point_texts)
                )
            citations = list(dict.fromkeys(
                evidence_id
                for item in positive_points[:3]
                if isinstance(item, dict)
                for evidence_id in item.get("evidence_ids", [])
                if isinstance(evidence_id, str)
            ))
            if citations:
                thesis_text += "\n\n**Evidence**\n" + "\n".join(
                    f"<{url}>"
                    for evidence_id in citations
                    if isinstance(
                        (url := thesis.get("evidence", {}).get(
                            evidence_id, {}
                        ).get("permalink")
                        or thesis.get("evidence", {}).get(
                            evidence_id, {}
                        ).get("source_url")
                        or thesis.get("evidence", {}).get(
                            evidence_id, {}
                        ).get("url")),
                        str,
                    )
                    and url.startswith("https://")
                )
        else:
            point_texts = []
            core_thesis = analysis.get("core_thesis")
            core_text = (
                core_thesis.get("text")
                if isinstance(core_thesis, dict) else core_thesis
            )
            heading = "Social read" if has_social_posts else "Token thesis"
            thesis_text = (
                f"**{heading}**\n> {core_text}"
                if isinstance(core_text, str) and core_text.strip()
                else ""
            )
        if not thesis_text:
            core_thesis = analysis.get("core_thesis")
            core_text = (
                core_thesis.get("text")
                if isinstance(core_thesis, dict) else core_thesis
            )
            if isinstance(core_text, str) and core_text.strip():
                heading = "Social read" if has_social_posts else "Token thesis"
                thesis_text = f"**{heading}**\n> {core_text.strip()}"
        if not has_social_posts:
            x_source = thesis_social.get("x_source", {})
            x_source = x_source if isinstance(x_source, dict) else {}
            failure_reason = x_source.get("failure_reason")
            evidence_note = {
                "timeout": "X post retrieval timed out; no post text was available.",
                "deadline_exceeded": "X post retrieval exceeded its time limit; no post text was available.",
                "rate_limited": "X rate-limited the post retrieval; no post text was available.",
            }.get(
                failure_reason,
                "No token-specific social posts were available for this thesis.",
            )
            if thesis_text:
                thesis_text += "\n\n"
            thesis_text += f"*Social evidence: {evidence_note}*"
        if not thesis_text:
            thesis_text = "Thesis text unavailable."
    elif callout.get("narrative_status") == "failed":
        thesis_text = "Thesis unavailable after bounded retries."
    else:
        thesis_text = "Thesis is being generated."
    thesis_text = hide_thesis_provider_names(str(thesis_text))
    if len(thesis_text) > 850:
        thesis_text = thesis_text[:847].rstrip() + "..."
    embed.add_field(name="Thesis", value=thesis_text, inline=False)
    embed.add_field(
        name="Market cap",
        value=_display(callout.get("entry_mcap"), "USD"),
        inline=False,
    )
    embed.add_field(
        name="Price change (5m / 1h)",
        value=(
            f"5m: {_provider_price_change_text(metrics, 'm5')}\n"
            f"1h: {_provider_price_change_text(metrics, 'h1')}"
        ),
        inline=False,
    )
    return embed


def _callout_digest_text(digest=None):
    recent, best, outcome_stats, _ = digest or callout_digest()
    lines = ["**Live-test scorecard Ã¢â‚¬â€ all tracked delivered callouts**"]
    win_rate = outcome_stats["win_rate_pct"]
    if win_rate is None:
        lines.append(
            "Win rate: unavailable until at least one callout has a fully "
            "observed 24-hour outcome."
        )
    else:
        lines.append(
            f"Win rate: **{win_rate:.1f}%** "
            f"({outcome_stats['wins']}/{outcome_stats['resolved']} scorable outcomes; "
            f"losses={outcome_stats['losses']}, "
            f"timeouts={outcome_stats['timeouts']} count as non-wins)."
        )
    lines.append(
        f"Pending={outcome_stats['pending']}; insufficient coverage="
        f"{outcome_stats['insufficient_coverage']} (excluded from win-rate denominator)."
    )
    average_return = outcome_stats.get("average_24h_outcome_return_pct")
    lines.append(
        "Average observed 24-hour outcome return: "
        + (
            f"**{average_return:+.2f}%** across scorable outcomes; not realized P&L."
            if average_return is not None
            else "unavailable until a scorable outcome resolves."
        )
    )
    median_latency = outcome_stats.get(
        "median_migration_to_callout_seconds"
    )
    p95_latency = outcome_stats.get("p95_migration_to_callout_seconds")
    speed_samples = outcome_stats.get("callout_speed_sample_count", 0)
    if median_latency is not None:
        lines.append(
            "Migration-to-callout speed: "
            f"median {median_latency:.0f}s, p95 {p95_latency:.0f}s "
            f"({speed_samples} verified migrations)."
        )
    lines.append("\n**Latest individual callouts**")
    if not recent:
        lines.append("No delivered automatic callouts yet.")
    for record in recent:
        lines.append(
            f"Ã¢â‚¬Â¢ {record['callout_ts']} Ã¢â‚¬â€ `{record['mint']}` Ã¢â‚¬â€ "
            f"callout mcap {_display(record['entry_mcap'], 'USD')}; "
            f"{_callout_confidence_text(record)} "
            f"{_callout_outcome_text(record)}"
        )
    return "\n".join(lines)[:1900]


def is_solana_mint(value):
    address = value.strip()
    if not 32 <= len(address) <= 44:
        return False

    number = 0
    for character in address:
        digit = BASE58_ALPHABET.find(character)
        if digit < 0:
            return False
        number = number * 58 + digit

    decoded_length = (number.bit_length() + 7) // 8
    leading_zero_bytes = len(address) - len(address.lstrip("1"))
    return decoded_length + leading_zero_bytes == 32


def analyze_mint(mint):
    database_uri = f"{DB_PATH.resolve().as_uri()}?mode=ro"
    connection = sqlite3.connect(database_uri, uri=True, timeout=30)
    try:
        return build_candidate_thesis(
            connection,
            mint,
        )
    finally:
        connection.close()


class HunterBot(commands.Bot):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.callout_task = None
        self.callout_scan_task = None
        self.callout_price_change_task = None
        self.thesis_task = None
        self.callout_channel = None
        self.test_only_callout_channel = None
        self._callout_channel_retry_at = 0.0
        self._test_only_channel_retry_at = 0.0
        self._callout_channel_access_error_logged = False
        self._dns_resolver = None

    async def login(self, token):
        # discord.py otherwise relies on Windows getaddrinfo alone. Install a
        # resolver that falls back to direct DNS before the first login HTTP
        # request, while keeping normal OS DNS as the primary path.
        if not isinstance(self.http.connector, aiohttp.BaseConnector):
            self._dns_resolver = DiscordFallbackResolver()
            self.http.connector = aiohttp.TCPConnector(
                resolver=self._dns_resolver,
                ttl_dns_cache=30,
            )
        await super().login(token)

    async def setup_hook(self):
        await self.tree.sync()
        if os.getenv("HUNTER_SUPERVISED") != "1":
            await asyncio.to_thread(initialize_callouts)
        self.callout_scan_task = asyncio.create_task(
            self._callout_scan_loop(), name="hunter-callout-scan"
        )
        self.callout_task = asyncio.create_task(
            self._callout_dispatch_loop(), name="hunter-callout-dispatch"
        )
        self.callout_price_change_task = asyncio.create_task(
            self._callout_price_change_loop(),
            name="hunter-callout-price-change",
        )
        self.thesis_task = asyncio.create_task(
            self._thesis_enrichment_loop(), name="hunter-thesis-enrichment"
        )

    async def on_ready(self):
        logger.info(
            "Discord bot connected user_id=%s.",
            self.user.id if self.user is not None else "unknown",
        )

    async def close(self):
        for task in (
            self.callout_scan_task,
            self.callout_task,
            self.callout_price_change_task,
            self.thesis_task,
        ):
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        try:
            await super().close()
        finally:
            resolver = self._dns_resolver
            self._dns_resolver = None
            if resolver is not None:
                await resolver.close()

    async def _thesis_enrichment_loop(self):
        await self.wait_until_ready()
        while not self.is_closed():
            try:
                processed = False
                for metric_set in ("MAIN", "TEST ONLY"):
                    result = await asyncio.to_thread(
                        process_next_callout_thesis_job,
                        metric_set,
                    )
                    processed = bool(result) or processed
            except Exception:
                logger.exception("Post-callout thesis worker failed.")
                processed = False
            await asyncio.sleep(10 if processed else 5)

    async def _callout_scan_loop(self):
        await self.wait_until_ready()
        while not self.is_closed():
            try:
                await asyncio.to_thread(scan_new_snapshots)
            except Exception:
                logger.exception("Automatic callout scan failed.")
            await asyncio.sleep(CALLOUT_SCAN_SECONDS)

    async def _callout_price_change_loop(self):
        """Collect exact-pair price history for pending eligibility checks."""
        await self.wait_until_ready()
        while not self.is_closed():
            try:
                processed = await asyncio.to_thread(
                    process_next_callout_price_change_job
                )
            except Exception:
                logger.exception("Exact-pair price history worker failed.")
                processed = False
            await asyncio.sleep(0.5 if processed else 2)

    async def _dispatch_test_only_callouts(self):
        pending = await asyncio.to_thread(get_queued_test_only_callouts)
        pending_mentions = await asyncio.to_thread(
            get_pending_test_only_callout_access_mentions
        )
        if not pending and not pending_mentions:
            return
        loop = asyncio.get_running_loop()
        if loop.time() < self._test_only_channel_retry_at:
            return
        if self.test_only_callout_channel is None:
            try:
                self.test_only_callout_channel = (
                    self.get_channel(TEST_ONLY_CALLOUT_CHANNEL_ID)
                    or await self.fetch_channel(TEST_ONLY_CALLOUT_CHANNEL_ID)
                )
            except discord.HTTPException as error:
                self._test_only_channel_retry_at = (
                    loop.time() + CALLOUT_CHANNEL_ACCESS_RETRY_SECONDS
                )
                logger.error(
                    "Could not access TEST ONLY callout channel id=%s; "
                    "retrying after %ss status=%s",
                    TEST_ONLY_CALLOUT_CHANNEL_ID,
                    CALLOUT_CHANNEL_ACCESS_RETRY_SECONDS,
                    getattr(error, "status", "unknown"),
                )
                return

        for callout in pending_mentions:
            await self._send_access_role_mention(callout, test_only=True)

        for callout in pending:
            try:
                embed = _callout_embed(callout)
            except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                logger.exception(
                    "Could not render TEST ONLY callout id=%s.",
                    callout.get("id"),
                )
                await asyncio.to_thread(
                    mark_test_only_callout_render_failed, callout["id"]
                )
                continue
            sending = await asyncio.to_thread(
                mark_test_only_callout_sending,
                callout["id"],
                TEST_ONLY_CALLOUT_CHANNEL_ID,
            )
            if not sending:
                continue
            try:
                message = await self.test_only_callout_channel.send(embed=embed)
            except aiohttp.ClientConnectorError as error:
                os_error = getattr(error, "os_error", None)
                await asyncio.to_thread(
                    mark_test_only_callout_delivery_error,
                    callout["id"],
                    f"Discord connection failed before delivery: "
                    f"{type(error).__name__}: {os_error}",
                    True,
                )
                logger.warning(
                    "TEST ONLY callout connection failed before delivery; "
                    "queued safe retry callout_id=%s error_type=%s",
                    callout["id"],
                    type(error).__name__,
                )
            except discord.HTTPException as error:
                retryable = getattr(error, "status", None) == 429
                await asyncio.to_thread(
                    mark_test_only_callout_delivery_error,
                    callout["id"],
                    f"Discord HTTP {getattr(error, 'status', 'unknown')}",
                    retryable,
                )
                logger.warning(
                    "TEST ONLY callout delivery failed id=%s status=%s.",
                    callout["id"],
                    getattr(error, "status", "unknown"),
                )
            except Exception:
                await asyncio.to_thread(
                    mark_test_only_callout_delivery_error,
                    callout["id"],
                    "Discord delivery outcome uncertain; inspect the test channel",
                    False,
                )
                logger.exception(
                    "TEST ONLY callout delivery outcome uncertain id=%s.",
                    callout["id"],
                )
            else:
                marked_sent = await asyncio.to_thread(
                    mark_test_only_callout_sent, callout["id"], message.id
                )
                if not marked_sent:
                    logger.error(
                        "Discord accepted TEST ONLY callout id=%s "
                        "message_id=%s, but Hunter did not persist delivery.",
                        callout["id"],
                        message.id,
                    )
                else:
                    logger.info(
                        "TEST ONLY callout delivered callout_id=%s "
                        "message_id=%s channel_id=%s",
                        callout["id"],
                        message.id,
                        TEST_ONLY_CALLOUT_CHANNEL_ID,
                    )
                    await self._send_access_role_mention(
                        callout, test_only=True
                    )

    async def _callout_dispatch_loop(self):
        await self.wait_until_ready()
        while not self.is_closed():
            try:
                pending = await asyncio.to_thread(get_queued_callouts)
                if self.callout_channel is None:
                    loop = asyncio.get_running_loop()
                    retry_in = self._callout_channel_retry_at - loop.time()
                    if retry_in > 0:
                        await asyncio.sleep(retry_in)
                        continue
                    self.callout_channel = self.get_channel(CALLOUT_CHANNEL_ID)
                    if self.callout_channel is None:
                        self.callout_channel = await self.fetch_channel(
                            CALLOUT_CHANNEL_ID
                        )
                    self._callout_channel_retry_at = 0.0
                    self._callout_channel_access_error_logged = False
                    logger.info(
                        "Discord callout channel ready channel_id=%s type=%s.",
                        CALLOUT_CHANNEL_ID,
                        type(self.callout_channel).__name__,
                    )
                pending_mentions = await asyncio.to_thread(
                    get_pending_callout_access_mentions
                )
                for callout in pending_mentions:
                    await self._send_access_role_mention(callout)
                for callout in pending:
                    try:
                        embed = _callout_embed(callout)
                    except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                        logger.exception(
                            "Could not render automatic callout id=%s.",
                            callout.get("id"),
                        )
                        await asyncio.to_thread(
                            mark_callout_render_failed, callout["id"]
                        )
                        continue
                    sending = await asyncio.to_thread(
                        mark_callout_sending,
                        callout["id"],
                        CALLOUT_CHANNEL_ID,
                    )
                    if not sending:
                        continue
                    loop = asyncio.get_running_loop()
                    send_started = loop.time()
                    queued_at_ms = None
                    try:
                        created_at = datetime.fromisoformat(
                            callout["created_at"].replace("Z", "+00:00")
                        )
                        if created_at.tzinfo is None:
                            created_at = created_at.replace(tzinfo=timezone.utc)
                        queued_at_ms = max(
                            0.0,
                            (datetime.now(timezone.utc) - created_at)
                            .total_seconds() * 1000,
                        )
                    except (KeyError, TypeError, ValueError):
                        pass
                    logger.info(
                        "Discord callout send started callout_id=%s "
                        "queue_wait_ms=%s",
                        callout["id"],
                        round(queued_at_ms, 1) if queued_at_ms is not None else "unknown",
                    )
                    try:
                        message = await self.callout_channel.send(embed=embed)
                    except aiohttp.ClientConnectorError as error:
                        # Connector failures occur before an HTTP connection
                        # can deliver the message, so retrying cannot duplicate
                        # a Discord post. Keep the durable queue item retryable.
                        os_error = getattr(error, "os_error", None)
                        await asyncio.to_thread(
                            mark_callout_delivery_error,
                            callout["id"],
                            f"Discord connection failed before delivery: "
                            f"{type(error).__name__}: {os_error}",
                            True,
                        )
                        logger.warning(
                            "Discord callout connection failed before delivery; "
                            "queued safe retry callout_id=%s error_type=%s "
                            "os_error=%s",
                            callout["id"],
                            type(error).__name__,
                            os_error,
                        )
                    except discord.HTTPException as error:
                        retryable = getattr(error, "status", None) == 429
                        await asyncio.to_thread(
                            mark_callout_delivery_error,
                            callout["id"],
                            f"Discord HTTP {getattr(error, 'status', 'unknown')}",
                            retryable,
                        )
                        logger.warning(
                            "Discord delivery failed for callout id=%s, status=%s.",
                            callout["id"],
                            getattr(error, "status", "unknown"),
                        )
                    except Exception:
                        await asyncio.to_thread(
                            mark_callout_delivery_error,
                            callout["id"],
                            "Discord delivery outcome uncertain; inspect the channel before retrying",
                            False,
                        )
                        logger.exception(
                            "Discord delivery outcome uncertain for callout id=%s.",
                            callout["id"],
                        )
                    else:
                        discord_send_ms = (loop.time() - send_started) * 1000
                        marked_sent = await asyncio.to_thread(
                            mark_callout_sent, callout["id"], message.id
                        )
                        if not marked_sent:
                            logger.error(
                                "Discord accepted callout id=%s message_id=%s, "
                                "but Hunter did not persist its delivery state.",
                                callout["id"],
                                message.id,
                            )
                        else:
                            logger.info(
                                "Discord callout delivered callout_id=%s "
                                "message_id=%s channel_id=%s queue_wait_ms=%s "
                                "discord_send_ms=%.1f",
                                callout["id"],
                                message.id,
                                CALLOUT_CHANNEL_ID,
                                round(queued_at_ms, 1)
                                if queued_at_ms is not None else "unknown",
                                discord_send_ms,
                            )
                            await self._send_access_role_mention(callout)
                await self._dispatch_test_only_callouts()
                outcome_updates = await asyncio.to_thread(
                    get_pending_callout_outcome_updates
                )
                for callout in outcome_updates:
                    try:
                        message = await self.callout_channel.fetch_message(
                            int(callout["discord_message_id"])
                        )
                        await message.edit(embed=_callout_embed(callout))
                    except discord.NotFound:
                        logger.info(
                            "Discord message for matured outcome is missing "
                            "or deleted; marking update terminally for "
                            "callout id=%s.",
                            callout["id"],
                        )
                        await asyncio.to_thread(
                            mark_callout_outcome_message_updated,
                            callout["id"],
                            True,
                        )
                    except discord.Forbidden as error:
                        logger.error(
                            "Could not update matured outcome on Discord for "
                            "callout id=%s: %s",
                            callout["id"],
                            error,
                        )
                        await asyncio.to_thread(
                            mark_callout_outcome_message_updated,
                            callout["id"],
                            True,
                        )
                    except (TypeError, ValueError) as error:
                        logger.error(
                            "Callout id=%s has an invalid Discord message ID: %s",
                            callout["id"],
                            error,
                        )
                        await asyncio.to_thread(
                            mark_callout_outcome_message_updated,
                            callout["id"],
                            True,
                        )
                    except discord.HTTPException as error:
                        logger.warning(
                            "Discord outcome update will be retried for "
                            "callout id=%s, status=%s.",
                            callout["id"],
                            getattr(error, "status", "unknown"),
                        )
                    else:
                        await asyncio.to_thread(
                            mark_callout_outcome_message_updated,
                            callout["id"],
                        )
                thesis_updates = await asyncio.to_thread(
                    get_pending_callout_thesis_message_updates
                )
                for callout in thesis_updates:
                    metric_set = callout.get("metric_set", "MAIN")
                    try:
                        channel = self.callout_channel
                        if metric_set == "TEST ONLY":
                            if self.test_only_callout_channel is None:
                                self.test_only_callout_channel = (
                                    self.get_channel(TEST_ONLY_CALLOUT_CHANNEL_ID)
                                    or await self.fetch_channel(
                                        TEST_ONLY_CALLOUT_CHANNEL_ID
                                    )
                                )
                            channel = self.test_only_callout_channel
                        message = await channel.fetch_message(
                            int(callout["discord_message_id"])
                        )
                        await message.edit(embed=_callout_embed(callout))
                    except discord.NotFound:
                        logger.info(
                            "Discord message for post-callout thesis is "
                            "missing or deleted; marking update terminally "
                            "for callout id=%s.",
                            callout["id"],
                        )
                        await asyncio.to_thread(
                            mark_callout_thesis_message_updated,
                            callout["id"],
                            True,
                            metric_set,
                        )
                    except discord.Forbidden as error:
                        logger.error(
                            "Could not update post-callout thesis on Discord "
                            "for callout id=%s: %s",
                            callout["id"],
                            error,
                        )
                        await asyncio.to_thread(
                            mark_callout_thesis_message_updated,
                            callout["id"],
                            True,
                            metric_set,
                        )
                    except (TypeError, ValueError) as error:
                        logger.error(
                            "Callout id=%s has an invalid Discord message ID: %s",
                            callout["id"],
                            error,
                        )
                        await asyncio.to_thread(
                            mark_callout_thesis_message_updated,
                            callout["id"],
                            True,
                            metric_set,
                        )
                    except discord.HTTPException as error:
                        logger.warning(
                            "Post-callout thesis update will be retried for "
                            "callout id=%s, status=%s.",
                            callout["id"],
                            getattr(error, "status", "unknown"),
                        )
                    else:
                        await asyncio.to_thread(
                            mark_callout_thesis_message_updated,
                            callout["id"],
                            False,
                            metric_set,
                        )
                price_change_updates = await asyncio.to_thread(
                    get_pending_callout_price_change_message_updates
                )
                for callout in price_change_updates:
                    try:
                        message = await self.callout_channel.fetch_message(
                            int(callout["discord_message_id"])
                        )
                        await message.edit(embed=_callout_embed(callout))
                    except discord.NotFound:
                        logger.info(
                            "Discord message for DexScreener price change is "
                            "missing or deleted; marking update terminally "
                            "for callout id=%s.",
                            callout["id"],
                        )
                        await asyncio.to_thread(
                            mark_callout_price_change_message_updated,
                            callout["id"],
                            True,
                        )
                    except discord.Forbidden as error:
                        logger.error(
                            "Could not update DexScreener price change on "
                            "Discord for callout id=%s: %s",
                            callout["id"],
                            error,
                        )
                        await asyncio.to_thread(
                            mark_callout_price_change_message_updated,
                            callout["id"],
                            True,
                        )
                    except (TypeError, ValueError) as error:
                        logger.error(
                            "Callout id=%s has an invalid Discord message ID: %s",
                            callout["id"],
                            error,
                        )
                        await asyncio.to_thread(
                            mark_callout_price_change_message_updated,
                            callout["id"],
                            True,
                        )
                    except discord.HTTPException as error:
                        logger.warning(
                            "DexScreener price change update will be retried "
                            "for callout id=%s, status=%s.",
                            callout["id"],
                            getattr(error, "status", "unknown"),
                        )
                    else:
                        await asyncio.to_thread(
                            mark_callout_price_change_message_updated,
                            callout["id"],
                        )
            except asyncio.CancelledError:
                raise
            except discord.Forbidden as error:
                loop = asyncio.get_running_loop()
                self._callout_channel_retry_at = (
                    loop.time() + CALLOUT_CHANNEL_ACCESS_RETRY_SECONDS
                )
                if not self._callout_channel_access_error_logged:
                    logger.error(
                        "Cannot access configured Discord callout channel "
                        "channel_id=%s; queued callouts are preserved. Verify "
                        "the channel ID, bot server membership, and View "
                        "Channel permission. Retrying in %s seconds: %s",
                        CALLOUT_CHANNEL_ID,
                        CALLOUT_CHANNEL_ACCESS_RETRY_SECONDS,
                        error,
                    )
                    self._callout_channel_access_error_logged = True
                await asyncio.sleep(CALLOUT_CHANNEL_ACCESS_RETRY_SECONDS)
                continue
            except Exception:
                logger.exception("Automatic callout dispatch failed.")
            await asyncio.sleep(CALLOUT_DISPATCH_SECONDS)

    async def _send_access_role_mention(self, callout, *, test_only=False):
        callout_id = callout.get("id")
        if test_only:
            channel = self.test_only_callout_channel
            mark_sending = mark_test_only_callout_access_mention_sending
            mark_result = mark_test_only_callout_access_mention_result
            metric_set = "TEST ONLY"
        else:
            channel = self.callout_channel
            mark_sending = mark_callout_access_mention_sending
            mark_result = mark_callout_access_mention_result
            metric_set = "MAIN"
        started = await asyncio.to_thread(
            mark_sending, callout_id
        )
        if not started:
            return
        guild = getattr(channel, "guild", None)
        role = next((
            candidate for candidate in getattr(guild, "roles", ())
            if candidate.name.casefold() == "access"
        ), None)
        if role is None and guild is not None:
            try:
                roles = await guild.fetch_roles()
                role = next((
                    candidate for candidate in roles
                    if candidate.name.casefold() == "access"
                ), None)
            except Exception as error:
                await asyncio.to_thread(
                    mark_result, callout_id,
                    sent=False, error=f"role_lookup_failed:{type(error).__name__}",
                )
                logger.exception(
                    "Could not resolve the Access role after %s callout id=%s.",
                    metric_set,
                    callout_id,
                )
                return
        if role is None:
            await asyncio.to_thread(
                mark_result, callout_id,
                sent=False, error="access_role_not_found",
            )
            logger.error(
                "Access role was not found after %s callout id=%s; "
                "mention skipped.",
                metric_set,
                callout_id,
            )
            return
        try:
            await channel.send(
                role.mention,
                allowed_mentions=discord.AllowedMentions(
                    roles=[role], users=False, everyone=False,
                    replied_user=False,
                ),
            )
        except Exception as error:
            await asyncio.to_thread(
                mark_result, callout_id,
                sent=False, error=f"{type(error).__name__}: {error}",
            )
            logger.exception(
                "Could not send Access role mention after %s callout id=%s.",
                metric_set,
                callout_id,
            )
            return
        await asyncio.to_thread(
            mark_result, callout_id, sent=True
        )
        logger.info(
            "Sent Access role mention after %s callout id=%s.",
            metric_set,
            callout_id,
        )


bot = HunterBot(
    command_prefix="!",
    intents=discord.Intents.none(),
)


@bot.tree.command(
    name="analyze",
    description="Create a research-only thesis for a Solana token mint.",
)
@app_commands.describe(mint="The Solana token mint address to analyze.")
async def analyze(interaction: discord.Interaction, mint: str):
    mint = mint.strip()
    if not is_solana_mint(mint):
        await interaction.response.send_message(
            "Invalid Solana mint address. Provide a base58 address that decodes "
            "to a 32-byte public key.",
            ephemeral=True,
        )
        return

    await interaction.response.defer(ephemeral=True, thinking=True)
    try:
        result = await asyncio.to_thread(analyze_mint, mint)
        token_analysis = result["token_analysis"]
        if token_analysis.get("status") == "no_found_snapshot":
            await interaction.followup.send(
                "No found snapshot for that mint exists in Hunter's database.",
                ephemeral=True,
            )
            return
        if token_analysis.get("status") != "available":
            await interaction.followup.send(
                "Hunter could not analyze this mint because no usable analysis "
                "snapshot is available.",
                ephemeral=True,
            )
            return

        thesis = result["research_thesis"]
        thesis_file = discord.File(
            io.BytesIO(thesis.encode("utf-8")),
            filename=f"hunter-analysis-{mint[:8]}.txt",
        )
        await interaction.followup.send(
            "Research-only analysis complete. The attached thesis separates "
            "available narrative evidence from token metrics and coverage; "
            "unavailable data is identified explicitly.",
            file=thesis_file,
            ephemeral=True,
        )
    except sqlite3.Error:
        logger.exception("SQLite error while analyzing a mint.")
        await interaction.followup.send(
            "Hunter could not read its database. Confirm the database exists "
            "and is accessible, then try again.",
            ephemeral=True,
        )
    except Exception:
        logger.exception("Unexpected analysis error.")
        await interaction.followup.send(
            "Hunter encountered an analysis error. The details were logged "
            "locally; please try again later.",
            ephemeral=True,
        )


@bot.tree.command(
    name="callouts",
    description="Show recent automatic callouts and observed performance.",
)
async def callouts(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True, thinking=True)
    try:
        digest = await asyncio.to_thread(callout_digest)
        message = _callout_digest_text(digest)
        _, _, _, report_records = digest
        report = discord.File(
            io.BytesIO(_callout_report_csv(report_records).encode("utf-8")),
            filename="hunter-live-callout-results.csv",
        )
        await interaction.followup.send(
            message,
            file=report,
            ephemeral=True,
        )
    except sqlite3.Error:
        logger.exception("SQLite error while loading callout performance.")
        await interaction.followup.send(
            "Hunter could not read callout performance data.",
            ephemeral=True,
        )
    except Exception:
        logger.exception("Unexpected callout digest error.")
        await interaction.followup.send(
            "Hunter could not prepare the callout summary.",
            ephemeral=True,
        )


def main():
    load_dotenv(ROOT / ".env", override=False)
    token = os.getenv("DISCORD_BOT_TOKEN", "").strip()
    if not token:
        raise RuntimeError(
            "DISCORD_BOT_TOKEN is not set. Configure it in the environment "
            "or in the project .env file."
        )
    global CALLOUT_CHANNEL_ID
    global TEST_ONLY_CALLOUT_CHANNEL_ID
    try:
        CALLOUT_CHANNEL_ID = int(
            os.getenv("HUNTER_CALLOUT_CHANNEL_ID", "").strip()
        )
    except ValueError as error:
        raise RuntimeError(
            "HUNTER_CALLOUT_CHANNEL_ID must be set to a Discord channel ID."
        ) from error
    if CALLOUT_CHANNEL_ID <= 0:
        raise RuntimeError(
            "HUNTER_CALLOUT_CHANNEL_ID must be a positive Discord channel ID."
        )
    try:
        TEST_ONLY_CALLOUT_CHANNEL_ID = int(
            os.getenv("HUNTER_TEST_ONLY_CALLOUT_CHANNEL_ID", "").strip()
        )
    except ValueError as error:
        raise RuntimeError(
            "HUNTER_TEST_ONLY_CALLOUT_CHANNEL_ID must be set to a "
            "Discord channel ID."
        ) from error
    if TEST_ONLY_CALLOUT_CHANNEL_ID <= 0:
        raise RuntimeError(
            "HUNTER_TEST_ONLY_CALLOUT_CHANNEL_ID must be a positive "
            "Discord channel ID."
        )
    _configure_logging()
    lock_path = runtime_lock_path(ROOT, "discord-bot")
    lock = ProcessLock(lock_path)
    try:
        lock.acquire()
    except ProcessAlreadyRunningError as error:
        record_runtime_process(
            ROOT, "discord-bot", DB_PATH, lock_path, "rejected",
            error=error,
        )
        logger.info("Discord bot already running; duplicate launch skipped.")
        print(
            "Discord bot already running; skipping duplicate launch: "
            f"{error}",
            flush=True,
        )
        return already_running_exit_code()
    record_runtime_process(
        ROOT, "discord-bot", DB_PATH, lock_path, "acquired"
    )
    try:
        try:
            # Let the Hunter supervisor restart the Discord child after a
            # transient gateway failure. discord.py 2.7 can dereference
            # self.ws.sequence when DNS fails before its first websocket is
            # assigned and its internal reconnect loop retries.
            bot.run(token, reconnect=False)
        except aiohttp.WSServerHandshakeError as error:
            if error.status == 429 or error.status >= 500:
                logger.warning(
                    "Transient Discord gateway handshake failure status=%s; "
                    "supervisor will retry.",
                    error.status,
                )
                raise SystemExit(75) from error
            raise
        except (aiohttp.ClientConnectorError, asyncio.TimeoutError) as error:
            logger.exception(
                "Discord gateway connection failed before it became ready; "
                "supervisor will retry service error_type=%s",
                type(error).__name__,
            )
            raise SystemExit(75) from error
    finally:
        lock.close()


if __name__ == "__main__":
    raise SystemExit(main() or 0)
