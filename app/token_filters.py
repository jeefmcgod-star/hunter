"""Hunter's local token filter profiles and conservative evaluator.

Inputs are individual Hunter-observed fields, not database connections.
"""

from copy import deepcopy
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum
import math
from typing import Any

MIN_TOTAL_FEES_PAID_SOL = 3.0


class CriterionStatus(str, Enum):
    PASS = "PASS"
    FAIL = "FAIL"
    UNSUPPORTED = "UNSUPPORTED"
    NOT_CONFIGURED = "NOT_CONFIGURED"


class OverallStatus(str, Enum):
    ELIGIBLE = "ELIGIBLE"
    INELIGIBLE = "INELIGIBLE"
    BLOCKED = "BLOCKED"


@dataclass(frozen=True)
class ObservedField:
    """Optional provenance metadata for a value supplied to the pure evaluator."""

    value: Any
    stale: bool = False
    observed_at: str | None = None
    unavailable_reason: str | None = None


@dataclass(frozen=True)
class CriterionResult:
    configured_value: Any
    observed_value: Any
    source_field: str | None
    status: CriterionStatus
    reason: str


@dataclass(frozen=True)
class ProfileEvaluation:
    profile_name: str
    status: OverallStatus
    criteria: dict[str, CriterionResult]
    summary: dict[str, int]


def _empty_bounds() -> dict[str, dict[str, int | None]]:
    return {
        name: {"min": None, "max": None}
        for name in (
            "marketCap",
            "holders",
            "fees",
            "transactions",
            "age",
            "userCount",
            "axiomCommunityMembers",
            "top10Holders",
            "devHolding",
            "snipers",
            "insiders",
            "bundle",
            "botUsers",
            "bondingCurve",
            "liquidity",
            "volume",
            "numBuys",
            "numSells",
            "numMigrations",
            "numDevPairs",
            "tweetAgeMins",
            "twitter",
            "twitterFollowers",
            "twitterFollowing",
        )
    }


def _common_settings(*, social_required: bool, tab: str) -> dict[str, Any]:
    return {
        "searchKeywords": [],
        "excludeKeywords": [],
        "bounds": _empty_bounds(),
        "twitterHandles": [],
        "atLeastOneSocial": social_required,
        "dexPaid": False,
        "twitterExists": False,
        "website": False,
        "telegram": False,
        "tiktok": False,
        "isStreaming": False,
        "mustEndInPump": False,
        "display": {
            "showPumpOffchain": True,
            "showCashback": True,
            "showBoosted": True,
            "showAgents": True,
            "showQuoteTokens": {
                "sol": True,
                "usdc": True,
                "usd1": True,
                "stock": True,
                "other": True,
            },
            "tab": tab,
        },
    }


_ALMOST_BONDED = _common_settings(social_required=True, tab="finalStretch")
_ALMOST_BONDED["protocols"] = {
    "enabled": [
        "pump", "mayhem", "launchLab", "virtualCurve", "launchACoin", "bonk",
        "bonkers", "boop", "surge", "moonshot", "moonshotApp", "heaven",
        "daosFun", "candle", "sugar", "jupiterStudio", "bags", "soar",
        "printr", "liquidAf", "riseRich", "stonkfun", "pve",
    ],
    "disabled": [
        "raydium", "pumpAmm", "meteoraAmm", "meteoraAmmV2", "liquidAfAmm",
        "orca", "wavebreak",
    ],
}
_ALMOST_BONDED["bounds"]["marketCap"]["min"] = 20_000
_ALMOST_BONDED["bounds"]["marketCap"]["max"] = 100_000
_ALMOST_BONDED["bounds"]["holders"]["min"] = 100
_ALMOST_BONDED["bounds"]["fees"]["min"] = 4
_ALMOST_BONDED["bounds"]["transactions"]["min"] = 100

_POST_BOND = _common_settings(social_required=False, tab="migrated")
_POST_BOND["atLeastOneSocial"] = True
_POST_BOND["bounds"]["marketCap"]["min"] = 20_000
_POST_BOND["bounds"]["marketCap"]["max"] = 100_000
_POST_BOND["bounds"]["fees"]["min"] = 1
_POST_BOND["required_disabled_authorities"] = (
    "mint_authority",
    "freeze_authority",
)

_PRE_MIGRATION = _common_settings(social_required=True, tab="finalStretch")
_PRE_MIGRATION["bounds"]["marketCap"]["min"] = 8_000
_PRE_MIGRATION["bounds"]["fees"]["min"] = 1
_PRE_MIGRATION["bounds"]["liquidity"]["min"] = 9_000
_PRE_MIGRATION["required_disabled_authorities"] = (
    "mint_authority",
    "freeze_authority",
)

_PROFILES = {
    "almost_bonded": _ALMOST_BONDED,
    "pre_migration": _PRE_MIGRATION,
    "post_bond": _POST_BOND,
}

_RANGE_FIELDS = {
    "marketCap": (
        "market_cap_usd",
        "exact-mint market snapshot market_cap_usd (USD)",
        "number",
    ),
    "holders": (
        "total_holders",
        "RugCheck.totalHolders -> security_observations.total_holders",
        "integer",
    ),
    "transactions": (
        "transactions_h24",
        "exact-mint market snapshot h24 buys + sells (rolling 24 hours)",
        "integer",
    ),
    "fees": (
        "global_fees_paid_sol",
        "Solana Tracker token-info risk.fees.total (SOL)",
        "number",
    ),
    "liquidity": (
        "liquidity_usd",
        "exact-mint Solana Tracker market snapshot liquidity_usd (USD)",
        "number",
    ),
}

# These are canonical IDs only where the provider returns the same exact ID.
# DexScreener labels are venue IDs, so only exact, unambiguous matches belong
# here; provider display names and transaction categories are not aliases.
_DEX_ID_PROTOCOLS = {
    "raydium": "raydium",
    "orca": "orca",
    "pumpswap": "pumpAmm",
}
_RUGCHECK_LAUNCHPAD_PROTOCOLS = {}


def _normalize_provider_id(value: Any) -> str | None:
    if not isinstance(value, str) or not value.strip():
        return None
    return value.strip().casefold()


def resolve_protocol(observation: dict[str, Any]) -> tuple[str | None, str, str]:
    """Resolve only exact provider evidence; conflicting evidence stays unknown."""
    found: list[tuple[str, str, str]] = []
    dex_id = _normalize_provider_id(observation.get("dex_id"))
    if dex_id is not None and dex_id in _DEX_ID_PROTOCOLS:
        found.append(("dexscreener", dex_id, _DEX_ID_PROTOCOLS[dex_id]))
    elif dex_id is not None:
        return None, f"dexscreener.dexId={dex_id}", "DexScreener venue ID has no verified canonical mapping."
    launchpad = _normalize_provider_id(observation.get("launchpad"))
    if launchpad is not None and launchpad in _RUGCHECK_LAUNCHPAD_PROTOCOLS:
        found.append(("rugcheck", launchpad, _RUGCHECK_LAUNCHPAD_PROTOCOLS[launchpad]))

    launchpad_raw = observation.get("launchpad")
    if isinstance(launchpad_raw, str) and launchpad_raw.strip():
        launchpad = _normalize_provider_id(launchpad_raw)
        if launchpad not in _RUGCHECK_LAUNCHPAD_PROTOCOLS:
            return None, f"rugcheck.launchpad={launchpad_raw.strip()}", "RugCheck launchpad name has no verified canonical mapping."

    if not found:
        evidence = ", ".join(
            field for field in ("dex_id", "launchpad")
            if observation.get(field) is not None
        ) or "none"
        return None, evidence, "No provider field contains an exact verified protocol ID."
    mapped = {item[2] for item in found}
    evidence = "; ".join(f"{provider}.{field}={value}" for provider, field, value in found)
    if len(mapped) != 1:
        return None, evidence, "Provider fields identify conflicting protocols."
    return next(iter(mapped)), evidence, "Exact provider identifier maps to one protocol."


def get_profile(profile_name: str) -> dict[str, Any]:
    """Return an independent copy of a supplied profile's complete settings."""
    try:
        return deepcopy(_PROFILES[profile_name])
    except KeyError as error:
        raise ValueError(f"Unknown profile: {profile_name!r}") from error


def _field_value(observation: dict[str, Any], field: str) -> tuple[Any, bool, str | None, bool]:
    if field not in observation:
        return None, False, None, False
    supplied = observation[field]
    if isinstance(supplied, ObservedField):
        return supplied.value, supplied.stale, supplied.observed_at, True
    return supplied, False, None, True


def _valid_number(value: Any, value_kind: str) -> bool:
    if isinstance(value, bool):
        return False
    if value_kind == "integer":
        return isinstance(value, int)
    if not isinstance(value, (int, float, Decimal)):
        return False
    try:
        return math.isfinite(value)
    except OverflowError:
        return False


def _evaluate_range(
    name: str,
    bounds: dict[str, int | None],
    observation: dict[str, Any],
) -> CriterionResult:
    configured = {key: bounds[key] for key in ("min", "max")}
    configured_bounds = {
        key: value for key, value in configured.items() if value is not None
    }
    if not configured_bounds:
        return CriterionResult(
            configured, None, None, CriterionStatus.NOT_CONFIGURED,
            "No minimum or maximum is configured.",
        )

    field, source_field, value_kind = _RANGE_FIELDS.get(
        name, (name, None, "number")
    )
    value, stale, observed_at, present = _field_value(observation, field)
    if not present:
        return CriterionResult(
            configured,
            {"state": "missing"},
            source_field,
            CriterionStatus.UNSUPPORTED,
            f"Required Hunter field {field!r} is missing.",
        )
    if isinstance(observation[field], ObservedField):
        unavailable_reason = observation[field].unavailable_reason
        if unavailable_reason is not None:
            return CriterionResult(
                configured,
                value,
                source_field,
                CriterionStatus.UNSUPPORTED,
                unavailable_reason,
            )
    if stale:
        return CriterionResult(
            configured,
            value,
            source_field,
            CriterionStatus.UNSUPPORTED,
            f"Observed field is marked stale (observed_at={observed_at!r}).",
        )
    if value is None:
        return CriterionResult(
            configured, None, source_field, CriterionStatus.UNSUPPORTED,
            f"Required Hunter field {field!r} is NULL.",
        )
    if not _valid_number(value, value_kind):
        return CriterionResult(
            configured, value, source_field, CriterionStatus.UNSUPPORTED,
            f"Required Hunter field {field!r} is malformed.",
        )
    if value < 0:
        return CriterionResult(
            configured, value, source_field, CriterionStatus.UNSUPPORTED,
            f"Required Hunter field {field!r} is negative and invalid.",
        )
    if "min" in configured_bounds and value < configured_bounds["min"]:
        return CriterionResult(
            configured, value, source_field, CriterionStatus.FAIL,
            f"Observed value is below the configured minimum "
            f"{configured_bounds['min']}.",
        )
    if "max" in configured_bounds and value > configured_bounds["max"]:
        return CriterionResult(
            configured, value, source_field, CriterionStatus.FAIL,
            f"Observed value is above the configured maximum "
            f"{configured_bounds['max']}.",
        )
    return CriterionResult(
        configured, value, source_field, CriterionStatus.PASS,
        "Observed value satisfies all configured bounds.",
    )


def _evaluate_keywords(
    name: str,
    configured: list[str],
) -> CriterionResult:
    return CriterionResult(
        configured,
        None,
        None,
        CriterionStatus.NOT_CONFIGURED,
        "Keyword list is empty; no keyword rule is configured.",
    )


def _evaluate_social(
    required: bool,
    observation: dict[str, Any],
) -> CriterionResult:
    source = "Solana Tracker exact-mint token.strictSocials"
    if not required:
        return CriterionResult(
            False, observation.get("has_social"), source,
            CriterionStatus.NOT_CONFIGURED,
            "False means no social-presence requirement; it does not require "
            "the absence of social links.",
        )
    value, stale, observed_at, present = _field_value(observation, "has_social")
    if not present:
        return CriterionResult(
            True, {"state": "missing"}, source, CriterionStatus.UNSUPPORTED,
            "Required Hunter field 'has_social' is missing.",
        )
    if isinstance(observation["has_social"], ObservedField):
        unavailable_reason = observation["has_social"].unavailable_reason
        if unavailable_reason is not None:
            return CriterionResult(
                True,
                value,
                source,
                CriterionStatus.UNSUPPORTED,
                unavailable_reason,
            )
    if stale:
        return CriterionResult(
            True, value, source, CriterionStatus.UNSUPPORTED,
            f"Observed field is marked stale (observed_at={observed_at!r}).",
        )
    if isinstance(value, bool):
        has_social = value
    elif isinstance(value, int) and value in (0, 1):
        has_social = bool(value)
    else:
        state = "NULL" if value is None else "malformed"
        return CriterionResult(
            True, value, source, CriterionStatus.UNSUPPORTED,
            f"Required Hunter field 'has_social' is {state}.",
        )
    return CriterionResult(
        True,
        value,
        source,
        CriterionStatus.PASS if has_social else CriterionStatus.FAIL,
        "At least one social link is present."
        if has_social else "No social link was observed.",
    )


def _evaluate_disabled_authority(
    name: str,
    observation: dict[str, Any],
) -> CriterionResult:
    evidence = observation.get("authority_evidence")
    fields = evidence.get("fields") if isinstance(evidence, dict) else None
    field = fields.get(name) if isinstance(fields, dict) else None
    claim = field.get("direct_claim") if isinstance(field, dict) else None
    direct_field = claim.get(name) if isinstance(claim, dict) else None
    valid_direct = (
        isinstance(evidence, dict)
        and evidence.get("source_kind") == "authority_evidence_resolution"
        and evidence.get("as_of") == observation.get("as_of")
        and isinstance(field, dict)
        and field.get("freshness_status") == "fresh"
        and isinstance(claim, dict)
        and claim.get("mint") == observation.get("mint")
        and claim.get("source") == "direct_rpc_getAccountInfo"
        and claim.get("source_kind") == "direct_on_chain_account"
        and claim.get("verification_status")
        == "verified_on_chain_at_observation"
        and claim.get("parse_status") == "verified"
        and isinstance(direct_field, dict)
        and direct_field.get("status") in {"present", "absent"}
    )
    if not valid_direct:
        return CriterionResult(
            "verified absent when observed",
            "unknown",
            f"Direct on-chain {name} (optional evidence)",
            CriterionStatus.NOT_CONFIGURED,
            "No fresh, exact-mint, verified direct observation is available. "
            "Authority status remains unknown and does not block otherwise "
            "eligible tokens; provider reports remain contextual only.",
        )
    # The validated direct claim remains authoritative if a provider disagrees.
    status = direct_field["status"]
    if status == "absent":
        return CriterionResult(
            "verified absent",
            status,
            f"Direct on-chain {name}",
            CriterionStatus.PASS,
            "Authority is verified absent in the fresh on-chain mint state.",
        )
    return CriterionResult(
        "verified absent",
        status,
        f"Direct on-chain {name}",
        CriterionStatus.FAIL,
        "Authority is currently present; automatic Post Bond eligibility "
        "requires it to be disabled.",
    )


def evaluate_profile(
    profile_name: str,
    observation: dict[str, Any],
) -> ProfileEvaluation:
    """Evaluate known Hunter fields without inferring provider equivalences."""
    profile = get_profile(profile_name)
    criteria: dict[str, CriterionResult] = {}
    for name, bounds in profile["bounds"].items():
        criteria[name] = _evaluate_range(name, bounds, observation)
    if "protocols" in profile:
        protocol, evidence, protocol_reason = resolve_protocol(observation)
        if protocol is None:
            protocol_status = CriterionStatus.UNSUPPORTED
            reason = protocol_reason
        elif protocol in profile["protocols"]["enabled"]:
            protocol_status = CriterionStatus.PASS
            reason = f"Resolved protocol {protocol!r} is enabled."
        elif protocol in profile["protocols"]["disabled"]:
            protocol_status = CriterionStatus.FAIL
            reason = f"Resolved protocol {protocol!r} is disabled."
        else:
            protocol_status = CriterionStatus.UNSUPPORTED
            reason = f"Resolved protocol {protocol!r} is absent from this profile."
        criteria["protocols"] = CriterionResult(
            profile["protocols"], protocol, evidence, protocol_status, reason,
        )
    criteria["searchKeywords"] = _evaluate_keywords(
        "searchKeywords", profile["searchKeywords"]
    )
    criteria["excludeKeywords"] = _evaluate_keywords(
        "excludeKeywords", profile["excludeKeywords"]
    )
    criteria["twitterHandles"] = _evaluate_keywords(
        "twitterHandles", profile["twitterHandles"]
    )
    criteria["atLeastOneSocial"] = _evaluate_social(
        profile["atLeastOneSocial"], observation
    )
    for authority in profile.get("required_disabled_authorities", ()):
        criteria[f"{authority}_disabled"] = _evaluate_disabled_authority(
            authority, observation
        )
    for key in (
        "dexPaid", "twitterExists", "website", "telegram", "tiktok",
        "isStreaming", "mustEndInPump",
    ):
        criteria[key] = CriterionResult(
            profile[key],
            observation.get(key),
            None,
            CriterionStatus.NOT_CONFIGURED,
            "The configured boolean is preserved, but its filter semantics "
            "are unverified; false is not interpreted as absence.",
        )

    counts = {status.value: 0 for status in CriterionStatus}
    for result in criteria.values():
        counts[result.status.value] += 1
    statuses = {result.status for result in criteria.values()}
    if CriterionStatus.UNSUPPORTED in statuses:
        overall = OverallStatus.BLOCKED
    elif CriterionStatus.FAIL in statuses:
        overall = OverallStatus.INELIGIBLE
    else:
        overall = OverallStatus.ELIGIBLE
    return ProfileEvaluation(profile_name, overall, criteria, counts)
