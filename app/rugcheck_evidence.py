"""Validation helpers for the decoded RugCheck full-report response.

RugCheck's published OpenAPI describes the full-report route without a 200
response schema. It separately documents integer score fields and a Risk
object in summary/other response types. These checks validate the known field
types and requested-mint identity; they do not certify undocumented score or
risk semantics.
"""

from datetime import datetime, timezone
import math


RECOGNIZED_REPORT_FIELDS = frozenset({
    "token", "score", "score_normalised", "rugged", "mintAuthority",
    "freezeAuthority", "creator", "creatorBalance", "totalHolders",
    "totalMarketLiquidity", "totalLPProviders", "graphInsidersDetected",
    "risks", "creatorTokens", "launchpad", "topHolders", "knownAccounts",
    "markets",
})

# These keys were present in a bounded, read-only v1 report fixture but are
# not in the published full-report schema or an established Hunter contract.
# They are retained in report_json and listed as raw-only; their presence does
# not make a report semantically valid or imply a meaning for their values.
OBSERVED_RAW_ONLY_FIELDS = frozenset({
    "detectedAt", "deployPlatform", "events", "fileMeta", "insiderNetworks",
    "lockerOwners", "lockerScanStatus", "lockers", "price", "tokenMeta",
    "tokenProgram", "tokenType", "token_extensions", "totalStableLiquidity",
    "transferFee", "validation", "verification",
})


def validate_report_identity(report, requested_mint):
    """Return semantic status and safe diagnostics for a decoded report."""
    if not isinstance(report, dict):
        return "invalid_payload", {"reason": "report_not_object"}
    if not RECOGNIZED_REPORT_FIELDS.intersection(report):
        return "incomplete", {"reason": "no_recognized_report_fields"}
    if "mint" not in report:
        return "identity_missing", {"reason": "report_mint_missing"}
    reported_mint = report.get("mint")
    if not isinstance(reported_mint, str) or not reported_mint:
        return "identity_invalid", {"reason": "report_mint_invalid"}
    if reported_mint != requested_mint:
        return "identity_mismatch", {"reason": "report_mint_mismatch"}
    invalid_fields = []
    observed_shape_checks = {
        "token": (dict, type(None)),
        "creator": (str, type(None)),
        "creatorBalance": (int, float, type(None)),
        "totalMarketLiquidity": (int, float, type(None)),
        "creatorTokens": (list, dict, type(None)),
        "launchpad": (dict, type(None)),
        "topHolders": (list, type(None)),
        "knownAccounts": (dict, type(None)),
        "markets": (list, type(None)),
        "tokenMeta": (dict, type(None)),
        "lockerOwners": (dict, type(None)),
        "lockers": (dict, type(None)),
        "events": (list, type(None)),
        "verification": (dict, type(None)),
        "validation": (dict, type(None)),
        "transferFee": (dict, type(None)),
    }
    for field, accepted_types in observed_shape_checks.items():
        if field not in report:
            continue
        value = report[field]
        if not isinstance(value, accepted_types):
            invalid_fields.append(field)
        elif field in {"creatorBalance", "totalMarketLiquidity"} and value is not None:
            if (
                not isinstance(value, (int, float))
                or isinstance(value, bool)
                or not math.isfinite(value)
            ):
                invalid_fields.append(field)
    for field in (
        "score", "score_normalised", "creatorBalance", "totalHolders",
        "totalMarketLiquidity", "totalLPProviders", "graphInsidersDetected",
    ):
        if field not in report or report[field] is None:
            continue
        value = report[field]
        valid = (
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            and math.isfinite(value)
        )
        if field in {"score", "score_normalised", "totalHolders", "totalLPProviders", "graphInsidersDetected"}:
            valid = valid and isinstance(value, int) and not isinstance(value, bool)
        if field in {"totalHolders", "totalLPProviders", "graphInsidersDetected"}:
            valid = valid and value >= 0
        if not valid:
            invalid_fields.append(field)
    if "rugged" in report and report["rugged"] is not None and not isinstance(
        report["rugged"], bool
    ):
        invalid_fields.append("rugged")
    if "topHolders" in report and report["topHolders"] is not None:
        holders = report["topHolders"]
        if not isinstance(holders, list) or any(
            not isinstance(holder, dict) for holder in holders
        ):
            invalid_fields.append("topHolders")
    risks = report.get("risks")
    risk_status = (
        "missing" if "risks" not in report
        else "null" if risks is None
        else "malformed" if not isinstance(risks, list)
        else "partial" if any(
            not isinstance(item, dict)
            or any(
                field in item and item[field] is not None
                and not isinstance(item[field], str)
                for field in ("description", "level", "name", "value")
            )
            or (
                "score" in item and item["score"] is not None
                and (not isinstance(item["score"], int) or isinstance(item["score"], bool))
            )
            for item in risks
        )
        else "valid"
    )
    if risk_status in {"malformed", "partial"}:
        invalid_fields.append("risks")
    invalid_fields = sorted(set(invalid_fields))
    return ("partial" if invalid_fields else "valid"), {
        "reason": None,
        "invalid_fields": invalid_fields,
        "raw_only_observed_fields": sorted(
            set(report).intersection(OBSERVED_RAW_ONLY_FIELDS)
        ),
        "unrecognized_fields_preserved_in_raw_report": sorted(
            field for field in report
            if field not in RECOGNIZED_REPORT_FIELDS
            and field not in OBSERVED_RAW_ONLY_FIELDS
        ),
        "risk_data_status": risk_status,
        "score_semantics": {
            "source": "RugCheck /v1/tokens/{mint}/report",
            "status": "provider_reported_unverified_semantics",
            "meaning": "The published OpenAPI gives integer field types but no score scale or interpretation.",
            "direction": "undocumented",
            "rating": "not documented as a full-report field",
            "safety_conclusion": "none; not a guarantee or independent safety verdict",
            "fields": {
                field: (
                    "missing" if field not in report
                    else "null" if report[field] is None
                    else "invalid_type" if field in invalid_fields
                    else "provider_value_semantics_unverified"
                )
                for field in ("score", "score_normalised")
            },
        },
        "risk_level_semantics": (
            "provider labels are retained; published schema has no enum or interpretation"
        ),
        "authority_object_semantics": (
            "observed root account-info object and nested token authority strings "
            "are preserved; relationship to independently verified on-chain state "
            "is not established by the full-report contract"
        ),
    }


def _aware_timestamp(value):
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(timezone.utc)


def classify_source_timestamp(value, field_present, observed_at):
    """Validate timestamp syntax/order without inventing an age cutoff.

    The RugCheck full-report OpenAPI does not define updatedAt/createdAt
    semantics or a maximum report age. ``timestamped_unbounded`` means only
    that an offset-aware timestamp is no later than Hunter's fetch time.
    """
    if not field_present:
        return "missing"
    if value is None:
        return "null"
    parsed = _aware_timestamp(value)
    observed = _aware_timestamp(observed_at)
    if parsed is None or observed is None:
        return "invalid"
    if parsed > observed:
        return "future"
    return "timestamped_unbounded"


def security_observation_status(
    http_status, report_parse_status, semantic_status, report_json_present
):
    """Classify transport, parse, and semantic validity independently."""
    if http_status is None:
        return "unknown"
    if http_status != 200:
        return "failed"
    if report_parse_status in {"invalid_json", "invalid_payload"}:
        return "invalid_response"
    if report_parse_status in {"not_received", "not_attempted"}:
        return "unavailable"
    if report_parse_status != "valid":
        return "unknown"
    if report_json_present is not True and report_json_present != 1:
        return "invalid_response"
    if semantic_status in {"identity_missing", "identity_invalid", "identity_mismatch"}:
        return semantic_status
    if semantic_status == "incomplete":
        return "incomplete_response"
    if semantic_status == "partial":
        return "partial"
    if semantic_status != "valid":
        return "unknown"
    return "observed"


def score_evidence(score, score_normalised, validation, observation_status,
                   freshness_status):
    """Describe RugCheck numeric score claims without assigning their meaning."""
    validation = validation if isinstance(validation, dict) else {}
    details = validation.get("score_semantics")
    details = details if isinstance(details, dict) else {}
    field_states = details.get("fields")
    field_states = field_states if isinstance(field_states, dict) else {}
    usable_observation = (
        observation_status in {"observed", "partial"}
        and freshness_status not in {"invalid", "future", "invalid_timestamp"}
    )
    fields = {}
    for name, value in (
        ("score", score), ("score_normalised", score_normalised),
    ):
        provider_state = field_states.get(name)
        if not usable_observation:
            state = "unavailable_due_to_observation_status"
        elif value is not None:
            state = "provider_value_semantics_unverified"
        elif provider_state in {"missing", "null", "invalid_type"}:
            state = provider_state
        else:
            state = "unavailable"
        fields[name] = {
            "value": value if usable_observation else None,
            "state": state,
            "unit_or_scale": "undocumented",
            "interpretation": "unverified provider value",
        }
    return {
        "source": "RugCheck /v1/tokens/{mint}/report",
        "observation_status": observation_status,
        "freshness_status": freshness_status,
        "status": (
            "provider_reported_unverified_semantics"
            if usable_observation and any(
                item["value"] is not None for item in fields.values()
            )
            else "unavailable_or_unverified"
        ),
        "fields": fields,
        "direction": "undocumented",
        "rating": {"value": None, "status": "not documented in full-report schema"},
        "safety_verdict": None,
        "threshold_policy": None,
    }
