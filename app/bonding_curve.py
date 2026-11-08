"""Approximate Pump.fun bonding-curve progress from PumpPortal reserves."""

import math


def estimate_curve_progress_pct(
    virtual_sol_reserves,
    initial_virtual_sol_reserves=30.0,
    graduation_virtual_sol_reserves=115.0,
):
    """Estimate reserve progress; the configured graduation target is tunable."""
    values = (
        virtual_sol_reserves,
        initial_virtual_sol_reserves,
        graduation_virtual_sol_reserves,
    )
    if any(
        isinstance(value, bool) or not isinstance(value, (int, float))
        or not math.isfinite(value)
        for value in values
    ):
        return None
    start = float(initial_virtual_sol_reserves)
    target = float(graduation_virtual_sol_reserves)
    current = float(virtual_sol_reserves)
    if start < 0 or target <= start or current < 0:
        return None
    return max(0.0, min(100.0, (current - start) / (target - start) * 100.0))
