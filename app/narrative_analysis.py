import json
import math
from datetime import datetime, timedelta, timezone


UTC = timezone.utc
SOCIAL_EVIDENCE_MAX_AGE = timedelta(hours=24)
SOCIAL_EVIDENCE_LIMIT = 100
SOCIAL_SELECT_FIELDS = (
    "provider",
    "observed_at",
    "source_timestamp",
    "mention_count",
    "unique_authors",
    "engagement_count",
    "promotion_activity",
    "narrative_tags_json",
    "source_links_json",
)
SOCIAL_COLUMNS = {
    "id",
    "provider",
    "observed_at",
    "source_timestamp",
    "mention_count",
    "unique_authors",
    "engagement_count",
    "promotion_activity",
    "narrative_tags_json",
    "source_links_json",
}


def _timestamp(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC)


def _json_list(value):
    try:
        parsed = json.loads(value or "[]")
    except (TypeError, json.JSONDecodeError):
        return []
    return parsed if isinstance(parsed, list) else []


def _nonnegative_number(value):
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < 0
    ):
        return None
    return value


def _unavailable(reason):
    return {
        "status": "unavailable",
        "narrative_summary": "No current narrative evidence is available.",
        "narrative_category": "unclassified",
        "narrative_strength": {
            "level": "weak",
            "basis": reason,
        },
        "observed_facts": [],
        "supporting_evidence": [],
        "attention": {
            "status": "unavailable",
            "trend": "unknown",
            "influential_accounts": {
                "status": "unavailable",
                "reason": "Stored observations contain no account identities.",
            },
            "developer_promotion": {
                "status": "unavailable",
                "reason": (
                    "Promotion counts are not attributed to developer accounts."
                ),
            },
        },
        "catalysts": {
            "status": "unavailable",
            "reason": "No catalyst or event source is integrated.",
        },
        "og_derivative_assessment": {
            "classification": "indeterminate",
            "reasoning": (
                "Stored observations do not verify narrative origin or "
                "copy relationships."
            ),
            "shared_theme_observations": [],
        },
        "positive_thesis": [],
        "counterarguments": [reason],
        "risks": [],
        "contradictions": [],
        "missing_stale_contradictory_evidence": {
            "missing": [reason],
            "stale": [],
            "timestamp_failures": 0,
        },
        "confidence": {
            "level": "low",
            "basis": reason,
        },
    }


def analyze_narrative(connection, mint, as_of):
    """Build a conservative narrative assessment from persisted evidence only."""
    analysis_time = _timestamp(as_of)
    if analysis_time is None:
        return _unavailable("A valid timezone-aware analysis timestamp is unavailable.")

    table = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='social_observations'"
    ).fetchone()
    if table is None:
        return _unavailable("The social_observations data source is unavailable.")

    columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(social_observations)"
        )
    }
    if not SOCIAL_COLUMNS.issubset(columns):
        return _unavailable(
            "The social_observations table lacks fields required for evidence analysis."
        )

    rows = connection.execute(
        """SELECT provider,observed_at,source_timestamp,mention_count,
                  unique_authors,engagement_count,promotion_activity,
                  narrative_tags_json,source_links_json
        FROM social_observations
        WHERE mint=? AND datetime(observed_at)<=datetime(?)
        ORDER BY datetime(observed_at) DESC,id DESC LIMIT ?""",
        (mint, analysis_time.isoformat(), SOCIAL_EVIDENCE_LIMIT),
    ).fetchall()

    recent = []
    stale = []
    timestamp_failures = 0
    for row in rows:
        item = dict(zip(SOCIAL_SELECT_FIELDS, row))
        observed_at = _timestamp(item["observed_at"])
        source_at = (
            _timestamp(item["source_timestamp"])
            if item["source_timestamp"] is not None
            else None
        )
        if observed_at is None or (
            item["source_timestamp"] is not None and source_at is None
        ):
            timestamp_failures += 1
            continue
        if observed_at > analysis_time or (
            source_at is not None and source_at > analysis_time
        ):
            continue

        tags = list(dict.fromkeys(
            tag.strip()
            for tag in _json_list(item["narrative_tags_json"])
            if isinstance(tag, str) and tag.strip()
        ))
        links = list(dict.fromkeys(
            link.strip()
            for link in _json_list(item["source_links_json"])
            if (
                isinstance(link, str)
                and link.strip().startswith("https://")
            )
        ))
        fact = {
            "provider": item["provider"],
            "observed_at": observed_at.isoformat(),
            "source_timestamp": source_at.isoformat() if source_at else None,
            "narrative_tags": tags,
            "mention_count": _nonnegative_number(item["mention_count"]),
            "unique_authors": _nonnegative_number(item["unique_authors"]),
            "engagement_count": _nonnegative_number(item["engagement_count"]),
            "promotion_activity": _nonnegative_number(
                item["promotion_activity"]
            ),
            "source_links": links,
        }
        if analysis_time - observed_at > SOCIAL_EVIDENCE_MAX_AGE:
            stale.append(fact)
        else:
            recent.append(fact)

    recent.sort(key=lambda fact: fact["observed_at"])
    stale.sort(key=lambda fact: fact["observed_at"], reverse=True)
    if not recent:
        reason = (
            "Only stale social observations are available."
            if stale
            else "No eligible social observations are available."
        )
        result = _unavailable(reason)
        result["status"] = "stale" if stale else "unavailable"
        result["missing_stale_contradictory_evidence"] = {
            "missing": [] if stale else [reason],
            "stale": stale,
            "timestamp_failures": timestamp_failures,
        }
        result["counterarguments"] = [reason]
        return result

    tag_counts = {}
    for fact in recent:
        for tag in fact["narrative_tags"]:
            tag_counts[tag] = tag_counts.get(tag, 0) + 1
    ranked_tags = sorted(tag_counts, key=lambda tag: (-tag_counts[tag], tag.casefold()))
    summary = (
        "Observed provider-supplied narrative tags: " + ", ".join(ranked_tags)
        if ranked_tags
        else "Current social observations contain no narrative tags."
    )
    category = (
        ranked_tags[0]
        if len(ranked_tags) == 1
        else "multiple observed themes"
        if ranked_tags
        else "unclassified"
    )

    providers = sorted({fact["provider"] for fact in recent if fact["provider"]})
    linked_facts = [fact for fact in recent if fact["source_links"]]
    metric_facts = [
        fact for fact in recent
        if any(
            fact[field] is not None
            for field in (
                "mention_count", "unique_authors", "engagement_count",
                "promotion_activity",
            )
        )
    ]

    attention_trend = "unknown"
    trend_provider = None
    contradictions = []
    provider_series = {}
    for fact in recent:
        if fact["provider"]:
            provider_series.setdefault(fact["provider"], []).append(fact)
    trend_rows = max(
        provider_series.values(),
        key=lambda values: (len(values), values[-1]["observed_at"]),
        default=[],
    )
    if (
        len(trend_rows) > 1
        and trend_rows[0]["observed_at"] < trend_rows[-1]["observed_at"]
    ):
        trend_provider = trend_rows[-1]["provider"]
        first, last = trend_rows[0], trend_rows[-1]
        start_mentions, end_mentions = (
            first["mention_count"], last["mention_count"]
        )
        start_authors, end_authors = (
            first["unique_authors"], last["unique_authors"]
        )
        if start_mentions is not None and end_mentions is not None:
            attention_trend = (
                "increased" if end_mentions > start_mentions
                else "decreased" if end_mentions < start_mentions
                else "unchanged"
            )
        if (
            start_mentions is not None
            and end_mentions is not None
            and start_authors is not None
            and end_authors is not None
            and (end_mentions - start_mentions)
            * (end_authors - start_authors) < 0
        ):
            contradictions.append({
                "type": "mixed_attention_signals",
                "provider": trend_provider,
                "evidence": (
                    f"mentions changed {start_mentions} to {end_mentions}; "
                    f"unique authors changed {start_authors} to {end_authors}"
                ),
                "interpretation": (
                    "Mention volume and distinct-author counts moved in "
                    "opposite directions; this may indicate concentration, "
                    "but does not establish coordinated promotion."
                ),
            })

    attention = {
        "status": "observed" if metric_facts else "unavailable",
        "trend": attention_trend,
        "trend_provider": trend_provider,
        "latest_observation": metric_facts[-1] if metric_facts else None,
        "influential_accounts": {
            "status": "unavailable",
            "reason": (
                "The source stores author counts, not account identities, "
                "reach, or influence."
            ),
        },
        "developer_promotion": {
            "status": "unavailable",
            "reason": (
                "Promotion activity is not attributed to developer accounts."
            ),
        },
    }

    repeated_tag = any(count >= 2 for count in tag_counts.values())
    has_attention = bool(metric_facts)
    has_link = bool(linked_facts)
    if (
        len(providers) >= 2
        and repeated_tag
        and has_attention
        and has_link
    ):
        strength = "strong"
        strength_basis = (
            "A theme recurs in current records from multiple providers, "
            "with attention metrics and source links. Provider independence "
            "and narrative relevance are not verified."
        )
    elif ranked_tags and (has_attention or has_link or len(recent) > 1):
        strength = "moderate"
        strength_basis = (
            "Current tagged evidence has at least one additional observation, "
            "attention measure, or source link; independent corroboration "
            "is limited."
        )
    else:
        strength = "weak"
        strength_basis = (
            "Current evidence is sparse, unlinked, or has no explicit "
            "narrative tags."
        )

    observed_facts = [
        {
            "provider": fact["provider"],
            "observed_at": fact["observed_at"],
            "source_timestamp": fact["source_timestamp"],
            "narrative_tags": fact["narrative_tags"],
            "mention_count": fact["mention_count"],
            "unique_authors": fact["unique_authors"],
            "engagement_count": fact["engagement_count"],
            "promotion_activity": fact["promotion_activity"],
        }
        for fact in recent
    ]
    source_links = list(dict.fromkeys(
        link for fact in recent for link in fact["source_links"]
    ))
    positive_thesis = (
        [f"Current provider records contain the repeated theme: {tag}."
         for tag in ranked_tags if tag_counts[tag] >= 2]
    )
    if attention_trend == "increased":
        positive_thesis.append(
            f"Recorded mention count increased within {trend_provider} observations."
        )
    counterarguments = []
    risks = []
    if stale:
        counterarguments.append(
            f"{len(stale)} older social observation(s) are outside the "
            "24-hour freshness window."
        )
    if len(providers) < 2:
        counterarguments.append(
            "Evidence comes from fewer than two observed providers."
        )
    if not source_links:
        counterarguments.append(
            "No source links are available to independently inspect the claims."
        )
    if contradictions:
        counterarguments.extend(
            item["interpretation"] for item in contradictions
        )
    promotion_records = [
        fact for fact in recent
        if fact["promotion_activity"] is not None
        and fact["promotion_activity"] > 0
    ]
    if promotion_records:
        risks.append({
            "type": "unattributed_promotion_activity",
            "evidence": (
                f"Provider-reported promotion activity is nonzero in "
                f"{len(promotion_records)} current observation(s)."
            ),
            "interpretation": (
                "The data does not identify promoter accounts or establish "
                "developer involvement or coordinated shilling."
            ),
        })
    if len(ranked_tags) > 1:
        risks.append({
            "type": "multiple_observed_themes",
            "evidence": ", ".join(ranked_tags),
            "interpretation": (
                "Multiple tags may indicate competing themes, but are not "
                "proof that the narrative claims contradict one another."
            ),
        })
    if not counterarguments:
        counterarguments.append(
            "Account influence, developer attribution, catalysts, and "
            "narrative origin are not established by available data."
        )

    confidence_level = (
        "moderate"
        if strength in {"strong", "moderate"} and not contradictions
        else "low"
    )
    return {
        "status": "observed",
        "narrative_summary": summary,
        "narrative_category": category,
        "narrative_strength": {
            "level": strength,
            "basis": strength_basis,
        },
        "observed_facts": observed_facts,
        "supporting_evidence": [
            {
                "provider": fact["provider"],
                "observed_at": fact["observed_at"],
                "narrative_tags": fact["narrative_tags"],
                "source_links": fact["source_links"],
            }
            for fact in recent
        ],
        "attention": attention,
        "catalysts": {
            "status": "unavailable",
            "reason": "No catalyst or event source is integrated.",
        },
        "og_derivative_assessment": {
            "classification": "indeterminate",
            "reasoning": (
                "Narrative tags describe topics, not token provenance. "
                "Available records contain no verified origin or copy "
                "relationship, so OG, early-related, and copycat status "
                "cannot be distinguished."
            ),
            "shared_theme_observations": [],
        },
        "positive_thesis": positive_thesis,
        "counterarguments": counterarguments,
        "risks": risks,
        "contradictions": contradictions,
        "missing_stale_contradictory_evidence": {
            "missing": [
                value["reason"]
                for value in (
                    attention["influential_accounts"],
                    attention["developer_promotion"],
                    {
                        "reason": "No catalyst or event source is integrated."
                    },
                    {
                        "reason": (
                            "Verified narrative-origin and copy relationships "
                            "are not stored."
                        )
                    },
                )
            ],
            "stale": stale,
            "timestamp_failures": timestamp_failures,
        },
        "confidence": {
            "level": confidence_level,
            "basis": (
                f"{len(recent)} current observation(s) from {len(providers)} "
                f"provider(s); {len(source_links)} source link(s). "
                "Confidence is capped at moderate because account identity, "
                "provider independence, and claim truth are unverified."
            ),
        },
    }
