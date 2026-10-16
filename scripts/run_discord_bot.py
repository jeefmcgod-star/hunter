import asyncio
import csv
import io
import json
import logging
import math
import os
import sqlite3
import sys
from pathlib import Path

import discord
from discord import app_commands
from discord.ext import commands
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.db import DB_PATH
from app.callouts import (
    callout_digest,
    get_queued_callouts,
    get_pending_callout_outcome_updates,
    get_pending_callout_peak_updates,
    initialize_callouts,
    mark_callout_delivery_error,
    mark_callout_outcome_message_updated,
    mark_callout_peak_message_updated,
    mark_callout_render_failed,
    mark_callout_sending,
    mark_callout_sent,
    scan_new_snapshots,
)
from app.thesis import build_candidate_thesis

BASE58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
logger = logging.getLogger("hunter.discord")
CALLOUT_CHANNEL_ID = None
CALLOUT_SCAN_SECONDS = 30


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


def _observed_peak_text(callout):
    entry_mcap = callout.get("entry_mcap")
    peak_mcap = callout.get("peak_mcap")
    peak_window_minutes = _callout_window_minutes(
        callout, "peak_window_minutes", 240
    )
    peak_window = _window_text(peak_window_minutes)
    peak_window_adjective = _window_adjective(peak_window_minutes)
    window_status = (
        f"Highest observed mcap in the first {peak_window}"
        if callout.get("peak_window_elapsed")
        else (
            "Highest observed mcap so far "
            f"({peak_window_adjective} window still open)"
        )
    )
    if (
        isinstance(entry_mcap, (int, float))
        and entry_mcap > 0
        and isinstance(peak_mcap, (int, float))
    ):
        change = (peak_mcap / entry_mcap - 1) * 100
        return (
            f"{window_status}: {_display(peak_mcap, 'USD')} "
            f"({change:+.2f}%) at {callout.get('peak_mcap_ts') or 'unknown time'}."
        )
    entry_price = callout.get("entry_price")
    peak_price = callout.get("peak_price")
    if (
        isinstance(entry_price, (int, float))
        and entry_price > 0
        and isinstance(peak_price, (int, float))
    ):
        change = (peak_price / entry_price - 1) * 100
        return (
            f"No observed market cap; highest observed price: "
            f"{_display(peak_price)} "
            f"({change:+.2f}%) at {callout.get('peak_price_ts') or 'unknown time'}."
        )
    return (
        f"{window_status}: unavailable; no later usable market observation."
    )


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
        return "Outcome tracking is unavailable for this older callout."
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
        return "Qualitative confidence: unavailable."
    directional = assessment.get("directional_confidence", {})
    if not isinstance(directional, dict):
        return "Qualitative confidence: unavailable."
    label = directional.get("label")
    if not isinstance(label, str):
        return "Qualitative confidence: unavailable."
    return (
        "Qualitative confidence: "
        f"{label.replace('_', ' ')} (not a probability)."
    )


def _callout_peak_mcap(callout):
    peak = _display(callout.get("peak_mcap"), "USD")
    entry = callout.get("entry_mcap")
    observed_peak = callout.get("peak_mcap")
    if (
        isinstance(entry, (int, float))
        and not isinstance(entry, bool)
        and entry > 0
        and isinstance(observed_peak, (int, float))
        and not isinstance(observed_peak, bool)
    ):
        return peak, (observed_peak / entry - 1) * 100
    return peak, None


def _callout_report_csv(records):
    output = io.StringIO(newline="")
    writer = csv.writer(output)
    writer.writerow(
        (
            "callout_time_utc",
            "token_ca_mint",
            "callout_market_cap_usd",
            "qualitative_confidence",
            "maximum_observed_market_cap_within_peak_window_usd",
            "maximum_observed_market_cap_peak_return_pct",
            "maximum_observed_token_price_within_peak_window_usd",
            "maximum_observed_token_price_peak_return_pct",
            "peak_window_elapsed",
            "outcome_status",
            "observed_peak_return_pct",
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
        _, peak_change = _callout_peak_mcap(record)
        peak_price = record.get("peak_price")
        entry_price = record.get("entry_price")
        peak_price_change = (
            (peak_price / entry_price - 1) * 100
            if isinstance(peak_price, (int, float))
            and not isinstance(peak_price, bool)
            and isinstance(entry_price, (int, float))
            and not isinstance(entry_price, bool)
            and entry_price > 0
            else None
        )
        writer.writerow(
            (
                record.get("callout_ts"),
                record.get("mint"),
                record.get("entry_mcap"),
                label or "unavailable",
                record.get("peak_mcap"),
                peak_change,
                peak_price,
                peak_price_change,
                record.get("peak_window_elapsed", 0),
                record.get("outcome_status"),
                record.get("outcome_return_pct"),
                record.get("outcome_resolved_ts"),
            )
        )
    return output.getvalue()


def _callout_embed(callout):
    features = json.loads(callout["decision_features_json"])
    assessment = json.loads(callout["assessment_json"])
    snapshot = features["snapshot"]
    mint = callout["mint"]
    embed = discord.Embed(
        title=f"Hunter automatic callout â€” {callout['stage']}",
        description=(
            f"**Token CA / mint:** `{mint}`\n"
            f"**Observed at:** {callout['callout_ts']}\n"
            f"**DEX / pool:** {snapshot.get('dex_id') or 'Unavailable'} / "
            f"`{snapshot.get('pair_address') or 'Unavailable'}`\n"
            f"**Pairing:** {snapshot.get('base_token_symbol') or 'Unknown'} "
            f"(`{snapshot.get('base_token_mint') or 'mint unavailable'}`) / "
            f"{snapshot.get('quote_token_symbol') or 'Unknown'} "
            f"(`{snapshot.get('quote_token_mint') or 'mint unavailable'}`); "
            f"target is {snapshot.get('target_token_side') or 'unknown'}\n"
            f"**Callout market cap:** {_display(callout.get('entry_mcap'), 'USD')}\n"
            f"**Target price / pair liquidity:** {_display(callout.get('entry_price'))} / "
            f"{_display(callout.get('entry_liquidity_usd'), 'USD')}\n\n"
            f"{_observed_peak_text(callout)}"
        ),
        url=f"https://dexscreener.com/solana/{mint}",
        color=0x4169E1,
    )
    embed.add_field(
        name="Live-test outcome / modeled reward",
        value=(
            f"{_callout_outcome_rule_text(callout)}\n"
            f"{_callout_outcome_text(callout)}\n"
            f"Resolved at: {_display(callout.get('outcome_resolved_ts'))}"
        )[:1024],
        inline=False,
    )
    market_preference = assessment.get("market_preference", {})
    preference_status = market_preference.get("status")
    preference_ratio = market_preference.get("ratio")
    if preference_status == "high_preference":
        preference_text = (
            f"HIGH PREFERENCE â€” 24-hour pair volume is "
            f"{preference_ratio:.2f}× market cap "
            f"(threshold {market_preference['threshold']:.1f}×)."
        )
    elif preference_status == "standard":
        preference_text = (
            f"Standard preference â€” 24-hour pair volume is "
            f"{preference_ratio:.2f}× market cap, below the "
            f"{market_preference['threshold']:.1f}× preference threshold."
        )
    else:
        preference_text = (
            "Unavailable â€” current 24-hour volume-to-market-cap data is "
            "missing or stale."
        )
    preference_text += " Informational only; not an eligibility requirement."
    embed.add_field(
        name="Non-compulsory callout preference",
        value=preference_text[:1024],
        inline=False,
    )
    security = features.get("security_observation") or {}
    security_status = (
        features.get("coverage", {}).get("security_observation_status", "unknown")
    )
    security_items = [
        f"status: {security_status}",
        f"RugCheck HTTP / parse / semantic: "
        f"{_display(security.get('http_status'))} / "
        f"{_display(security.get('report_parse_status'))} / "
        f"{_display(security.get('report_semantic_status'))}",
        f"RugCheck observed / source time: "
        f"{_display(security.get('observed_at'))} / "
        f"{_display(security.get('source_timestamp'))}",
        f"RugCheck score: {_display(security.get('score'))}",
        f"normalized score: {_display(security.get('score_normalised'))}",
        f"rugged flag: {_display(security.get('rugged'))}",
        f"reported holders: {_display(security.get('total_holders'))}",
        f"creator balance: {_display(security.get('creator_balance_pct'), '%')}",
        f"danger / warning risks: "
        f"{_display(security.get('danger_risk_count'))} / "
        f"{_display(security.get('warn_risk_count'))}",
        f"LP providers / graph insiders: "
        f"{_display(security.get('total_lp_providers'))} / "
        f"{_display(security.get('graph_insiders'))}",
        f"pool held / top non-pool holders: "
        f"{_display(security.get('pool_held_pct'), '%')} / "
        f"{_display(security.get('top1_nonpool_pct'), '%')}, "
        f"{_display(security.get('top5_nonpool_pct'), '%')}, "
        f"{_display(security.get('top10_nonpool_pct'), '%')}",
        f"authority state: {_authority_summary(security)}",
    ]
    security_items.extend(
        f"â€¢ {item}"
        for item in assessment.get("rug_risk_observations", [])
    )
    embed.add_field(
        name="Security / rug-risk observations",
        value="\n".join(security_items)[:1024],
        inline=False,
    )
    lp_lock_items = assessment.get("lp_lock_observations", [])
    embed.add_field(
        name="RugCheck LP-lock claims",
        value=(
            "\n".join(f"â€¢ {item}" for item in lp_lock_items)[:1024]
            if lp_lock_items
            else "No valid, identity-matched RugCheck LP-lock claim available."
        ),
        inline=False,
    )
    lifecycle = assessment.get("lifecycle_evidence", {})
    if lifecycle:
        lifecycle_items = [
            f"status / source: {_display(lifecycle.get('status'))} / "
            f"{_display(lifecycle.get('source'))}",
            f"launchpad / observed: {_display(lifecycle.get('launchpad'))} / "
            f"{_display(lifecycle.get('observed_at'))}",
            f"migration signature: {_display(lifecycle.get('migration_signature'))}",
            f"destination pool: {_display(lifecycle.get('destination_pool'))}",
            "verified completion and migration instruction: "
            f"{_display(lifecycle.get('migration_evidence_verified'))}",
        ]
        embed.add_field(
            name="Verified lifecycle evidence",
            value="\n".join(lifecycle_items)[:1024],
            inline=False,
        )
    metric_groups = (
        assessment.get("metric_observations", {}).get("groups", {})
    )
    for group_name, group in metric_groups.items():
        observed = group.get("observed", {})
        missing = group.get("missing_fields", [])
        lines = [
            f"{key}: {_display(value, 'USD' if key.endswith('_usd') else '%' if key.endswith('_pct') else '')}"
            for key, value in observed.items()
        ]
        lines.insert(0, f"Coverage status: {group.get('status', 'unknown')}")
        if missing:
            lines.append(f"Unavailable fields: {len(missing)}")
        if not lines:
            continue
        chunks = []
        current = []
        current_length = 0
        for line in lines:
            line_length = len(line) + (1 if current else 0)
            if current and current_length + line_length > 950:
                chunks.append("\n".join(current))
                current = []
                current_length = 0
                line_length = len(line)
            current.append(line)
            current_length += line_length
        if current:
            chunks.append("\n".join(current))
        for chunk_index, chunk in enumerate(chunks, start=1):
            suffix = f" ({chunk_index}/{len(chunks)})" if len(chunks) > 1 else ""
            embed.add_field(
                name=f"Steps 1-4 {group_name}{suffix}"[:256],
                value=chunk,
                inline=False,
            )
    directional = assessment.get("directional_confidence", {})
    directional_counts = directional.get("counts", {})
    directional_items = [
        (
            "Qualitative confidence label (not a probability): "
            f"{directional.get('label', 'unavailable').replace('_', ' ')}"
        ),
        f"Market data: {directional.get('market_data_status', 'unknown')}",
        (
            "Groups â€” bullish: "
            f"{directional_counts.get('bullish_groups', 0)}, bearish: "
            f"{directional_counts.get('bearish_groups', 0)}, mixed: "
            f"{directional_counts.get('mixed_groups', 0)}, unknown: "
            f"{directional_counts.get('unknown_groups', 0)}"
        ),
    ]
    directional_items.extend(
        f"{group.get('name', 'signal')}: {group.get('state', 'unknown')}"
        for group in directional.get("groups", [])
    )
    directional_items.append(
        "Qualitative signal tally; not a probability or prediction."
    )
    embed.add_field(
        name="Confidence / directional evidence (not a probability)",
        value="\n".join(directional_items)[:1024],
        inline=False,
    )
    market_risks = assessment.get("market_risk_observations", [])
    embed.add_field(
        name="Market risk observations",
        value=(
            "\n".join(f"â€¢ {item}" for item in market_risks)[:1024]
            if market_risks
            else "No separate market-risk observation reported."
        ),
        inline=False,
    )
    pro_buyer = assessment.get("kol_wallet_observation") or assessment.get("pro_buyer_observation", {})
    pro_count = pro_buyer.get("distinct_buyer_count", pro_buyer.get("qualified_wallet_count"))
    pro_status = pro_buyer.get("status", "unavailable")
    if isinstance(pro_count, int) and not isinstance(pro_count, bool) and pro_count >= 0:
        if pro_count >= 7:
            activity = "Positive signal (7+ distinct wallets)"
        elif pro_count >= 2:
            activity = "Neutral range (2-6 distinct wallets)"
        else:
            activity = "Below 2 observed; coverage is incomplete"
        count_text = str(pro_count)
    else:
        activity = "Insufficient data; not zero"
        count_text = "Unavailable"
    wallet_activity = pro_buyer.get("last_activity_by_wallet", [])
    last_wallets = ", ".join(
        f"{item.get('name') or item.get('wallet')} {item.get('side')}"
        for item in wallet_activity[-4:] if isinstance(item, dict)
    )
    embed.add_field(
        name="Tracked KOL wallet activity (informational)",
        value=(
            f"24h distinct buyers: {count_text} — {activity}\n"
            f"Last activity: {pro_buyer.get('last_activity_at') or 'unavailable'}\n"
            f"Recent wallets: {last_wallets or 'none observed'}\n"
            f"Holding status: {pro_buyer.get('holding_status', 'unknown_not_fetched')}; "
            f"coverage: {pro_status}. Not an eligibility check."
        )[:1024],
        inline=False,
    )
    bundler = assessment.get("bundler_observation", {})
    bundler_pct = bundler.get("total_percentage")
    bundler_display = (
        f"{bundler_pct:g}% ({bundler.get('risk_band', 'uncategorized')})"
        if isinstance(bundler_pct, (int, float)) and not isinstance(bundler_pct, bool)
        else "Unavailable"
    )
    embed.add_field(
        name="Bundler supply exposure (informational)",
        value=(
            f"Coordinated wallet share: {bundler_display}; "
            f"wallets: {bundler.get('count', 'unknown')}; "
            f"observed: {bundler.get('observed_at') or 'unavailable'}; "
            f"data status: {bundler.get('status', 'unavailable')}. "
            "Not an eligibility check."
        )[:1024], inline=False,
    )
    runner_items = assessment.get("supporting_evidence", [])[:4]
    conflict_items = assessment.get("conflicting_evidence", [])[:4]
    embed.add_field(
        name="Bullish supporting evidence",
        value=(
            "\n".join(f"â€¢ {item}" for item in runner_items)
            if runner_items
            else "No supporting directional evidence available."
        )[:1024],
        inline=True,
    )
    embed.add_field(
        name="Conflicting evidence",
        value=(
            "\n".join(f"â€¢ {item}" for item in conflict_items)
            if conflict_items
            else "No conflicting directional evidence available."
        )[:1024],
        inline=True,
    )
    coverage_items = []
    for group, state in assessment.get("metric_coverage", {}).items():
        status = state.get("status", "unknown")
        missing = state.get("missing_fields", [])
        suffix = f"; missing: {', '.join(missing[:4])}" if missing else ""
        coverage_items.append(f"{group}: {status}{suffix}")
    for group, state in assessment.get("collection_coverage", {}).items():
        coverage_items.append(
            f"{group} collection: {state.get('status', 'unknown')}"
        )
    coverage_items.extend(assessment.get("coverage_caveats", []))
    embed.add_field(
        name="Coverage caveats",
        value=(
            "\n".join(f"â€¢ {item}" for item in coverage_items)
            if coverage_items
            else "No additional group-level coverage caveats reported."
        )[:1024],
        inline=False,
    )
    links = [
        f"[DexScreener](https://dexscreener.com/solana/{mint})",
        f"[Bubblemaps](https://app.bubblemaps.io/sol/token/{mint})",
        f"[Axiom](https://axiom.trade/t/{mint})",
    ]
    links.extend(
        f"[Social evidence {index}]({url})"
        for index, url in enumerate(features.get("social_links", []), start=1)
    )
    if not features.get("social_links"):
        links.append("Social evidence links: unavailable.")
    embed.add_field(
        name="Links / narrative",
        value=" â€¢ ".join(links)[:1024],
        inline=False,
    )
    groq_analysis = assessment.get("groq_narrative_thesis", {})
    if groq_analysis:
        groq_lines = [f"Status: {groq_analysis.get('status', 'unknown')} (AI analysis; not verified fact)"]
        if groq_analysis.get("website_status"):
            groq_lines.append(f"Website: {groq_analysis['website_status']}")
        if groq_analysis.get("thesis"):
            groq_lines.append(f"Thesis: {groq_analysis['thesis']}")
        if groq_analysis.get("attention"):
            groq_lines.append(f"Attention: {groq_analysis['attention']}")
        for item in groq_analysis.get("counterarguments", [])[:2]:
            groq_lines.append(f"Counter: {item.get('text', '')}")
        if groq_analysis.get("missing_information"):
            groq_lines.append("Missing: " + "; ".join(groq_analysis["missing_information"][:2]))
        groq_lines.append("Evidence IDs: " + (", ".join(groq_analysis.get("evidence_ids", [])[:8]) or "none"))
        embed.add_field(name="Groq narrative / thesis (AI interpretation)", value="\n".join(groq_lines)[:1024], inline=False)
    embed.set_footer(
        text=(
            "Research only â€¢ observed values are not a final lifetime high â€¢ "
            "no predicted ceiling or trading instruction"
        )
    )
    return embed


def _callout_digest_text(digest=None):
    recent, best, outcome_stats, _ = digest or callout_digest()
    lines = ["**Live-test scorecard â€” all tracked delivered callouts**"]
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
    average_return = outcome_stats["average_peak_return_pct"]
    lines.append(
        "Average observed 24-hour peak return: "
        + (
            f"**{average_return:+.2f}%** across scorable outcomes; not realized P&L."
            if average_return is not None
            else "unavailable until a scorable outcome resolves."
        )
    )
    lines.append("\n**Latest individual callouts**")
    if not recent:
        lines.append("No delivered automatic callouts yet.")
    for record in recent:
        peak_mcap, peak_change = _callout_peak_mcap(record)
        peak_window = _window_text(
            _callout_window_minutes(record, "peak_window_minutes", 240)
        )
        peak_text = (
            f"max observed mcap in first {peak_window} {peak_mcap}"
            if record.get("peak_window_elapsed")
            else f"max observed mcap so far {peak_mcap} ({peak_window} window open)"
        )
        if peak_change is not None:
            peak_text += f" ({peak_change:+.2f}%)"
        lines.append(
            f"â€¢ {record['callout_ts']} â€” `{record['mint']}` â€” "
            f"callout mcap {_display(record['entry_mcap'], 'USD')}; "
            f"{_callout_confidence_text(record)} "
            f"{_callout_outcome_text(record)}; {peak_text}"
        )
    lines.append(
        "\n**Highest-performing coin among elapsed 24-hour windows**"
    )
    if best is None:
        lines.append("Unavailable: no comparable callout market data.")
    else:
        performance, basis, record = best
        lines.append(
            f"`{record['mint']}` ({record['stage']}): observed peak "
            f"{performance:+.2f}% by {basis} in the first 24 hours, based on "
            f"samples through "
            f"{record.get('peak_mcap_ts') or record.get('peak_price_ts') or 'unknown time'}. "
            f"Callout mcap: {_display(record.get('entry_mcap'), 'USD')}. "
            "This is not a guaranteed final lifetime high."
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
        self.callout_channel = None

    async def setup_hook(self):
        await self.tree.sync()
        if os.getenv("HUNTER_SUPERVISED") != "1":
            await asyncio.to_thread(initialize_callouts)
        self.callout_task = asyncio.create_task(
            self._callout_dispatch_loop(), name="hunter-callout-dispatch"
        )

    async def close(self):
        if self.callout_task is not None:
            self.callout_task.cancel()
            try:
                await self.callout_task
            except asyncio.CancelledError:
                pass
        await super().close()

    async def _callout_dispatch_loop(self):
        await self.wait_until_ready()
        while not self.is_closed():
            try:
                await asyncio.to_thread(scan_new_snapshots)
                pending = await asyncio.to_thread(get_queued_callouts)
                if self.callout_channel is None:
                    self.callout_channel = self.get_channel(CALLOUT_CHANNEL_ID)
                    if self.callout_channel is None:
                        self.callout_channel = await self.fetch_channel(
                            CALLOUT_CHANNEL_ID
                        )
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
                    try:
                        message = await self.callout_channel.send(embed=embed)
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
                        await asyncio.to_thread(
                            mark_callout_sent, callout["id"], message.id
                        )
                outcome_updates = await asyncio.to_thread(
                    get_pending_callout_outcome_updates
                )
                for callout in outcome_updates:
                    try:
                        message = await self.callout_channel.fetch_message(
                            int(callout["discord_message_id"])
                        )
                        await message.edit(embed=_callout_embed(callout))
                    except (discord.NotFound, discord.Forbidden) as error:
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
                peak_updates = await asyncio.to_thread(
                    get_pending_callout_peak_updates
                )
                for callout in peak_updates:
                    try:
                        message = await self.callout_channel.fetch_message(
                            int(callout["discord_message_id"])
                        )
                        await message.edit(embed=_callout_embed(callout))
                    except (discord.NotFound, discord.Forbidden) as error:
                        logger.error(
                            "Could not update the observed peak on Discord "
                            "for callout id=%s: %s",
                            callout["id"],
                            error,
                        )
                        await asyncio.to_thread(
                            mark_callout_peak_message_updated,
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
                            mark_callout_peak_message_updated,
                            callout["id"],
                            True,
                        )
                    except discord.HTTPException as error:
                        logger.warning(
                            "Discord peak update will be retried for "
                            "callout id=%s, status=%s.",
                            callout["id"],
                            getattr(error, "status", "unknown"),
                        )
                    else:
                        await asyncio.to_thread(
                            mark_callout_peak_message_updated,
                            callout["id"],
                        )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Automatic callout scan or dispatch failed.")
            await asyncio.sleep(CALLOUT_SCAN_SECONDS)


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
    logging.basicConfig(level=logging.INFO)
    bot.run(token)


if __name__ == "__main__":
    main()



