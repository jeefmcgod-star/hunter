"""Shared contract for supported frozen market rule fields."""


FROZEN_RULE_FIELDS = frozenset({
    "liquidity_usd",
    "buy_ratio_h24",
    "volume_h24_usd",
    "volume_to_market_cap_h24",
    "price_change_m5_pct",
    "price_change_h1_pct",
})


def validate_frozen_rule_fields(rule):
    """Reject a frozen rule only when a field has no supported evaluator."""
    conditions = rule.get("conditions") if isinstance(rule, dict) else None
    if not isinstance(conditions, list):
        raise ValueError("Frozen rule conditions must be a list.")
    for condition in conditions:
        field = condition.get("field") if isinstance(condition, dict) else None
        if field not in FROZEN_RULE_FIELDS:
            raise ValueError(f"Unsupported frozen-rule field: {field!r}")
