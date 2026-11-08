"""Shared resolution for displayed and gated short-window price momentum."""

import math


def _numeric(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        return float(value) if math.isfinite(value) else None
    except OverflowError:
        return None


def resolve_momentum_window(metrics, window):
    """Return one shared momentum value, preserving provider disagreements."""
    derived = _numeric(metrics.get(f"price_return_{window}_pct"))
    provider = _numeric(metrics.get(f"price_change_{window}_pct"))
    if derived is not None and provider is not None:
        direction_conflict = (
            (derived < 0 <= provider)
            or (provider < 0 <= derived)
            or (derived > 0 >= provider)
            or (provider > 0 >= derived)
        )
        if direction_conflict:
            return {
                "status": "conflict",
                "value": None,
                "source": "derived_and_provider",
                "derived": derived,
                "provider": provider,
            }
        return {
            "status": "available",
            "value": derived,
            "source": "observed_history",
            "derived": derived,
            "provider": provider,
        }
    value = derived if derived is not None else provider
    return {
        "status": "available" if value is not None else "unknown",
        "value": value,
        "source": (
            "observed_history" if derived is not None
            else "provider" if provider is not None else "unavailable"
        ),
        "derived": derived,
        "provider": provider,
    }
