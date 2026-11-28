import math
import statistics
from datetime import datetime, timedelta, timezone


WINDOWS_MINUTES = {
    "m1": 1,
    "m5": 5,
    "h1": 60,
    "h6": 360,
    "h24": 1440,
}


def _timestamp(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _number(value):
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
    ):
        return None
    return float(value) if math.isfinite(value) else None


def _nearest_prior(points, cutoff, field, max_gap_minutes):
    candidates = [
        point for point in points
        if point["timestamp"] <= cutoff and point.get(field) is not None
    ]
    if not candidates:
        return None
    point = candidates[-1]
    return (
        point
        if cutoff - point["timestamp"] <= timedelta(minutes=max_gap_minutes)
        else None
    )


def _window_is_covered(points, field, start, end, max_gap_minutes):
    gap = timedelta(minutes=max_gap_minutes)
    observations = [
        point for point in points
        if start - gap <= point["timestamp"] <= end
        and point.get(field) is not None
        and point[field] > 0
    ]
    in_window = [
        point for point in observations
        if start <= point["timestamp"] <= end
    ]
    if len(in_window) < 3 or not observations:
        return False
    if observations[0]["timestamp"] > start or end - observations[-1]["timestamp"] > gap:
        return False
    return all(
        later["timestamp"] - earlier["timestamp"] <= gap
        for earlier, later in zip(observations, observations[1:])
    )


def _return_pct(current, previous):
    if current is None or previous is None or previous == 0:
        return None
    return (current / previous - 1) * 100


def _path_metrics(points, field):
    values = [point.get(field) for point in points]
    values = [value for value in values if value is not None and value > 0]
    if len(values) < 2:
        return None, None
    returns = [
        math.log(current / previous) * 100
        for previous, current in zip(values, values[1:])
        if previous > 0 and current > 0
    ]
    volatility = statistics.pstdev(returns) if len(returns) >= 2 else None
    peak = values[0]
    max_drawdown = 0.0
    for value in values:
        peak = max(peak, value)
        max_drawdown = max(max_drawdown, (peak - value) / peak * 100)
    return volatility, max_drawdown


def derive_market_metrics(current, history, thresholds):
    """Derive point-in-time features only from provider values and observations."""
    now = _timestamp(current.get("ts"))
    price = _number(current.get("price_usd"))
    if price is not None and price <= 0:
        price = None
    liquidity = _number(current.get("liquidity_usd"))
    points = []
    for row in history:
        timestamp = _timestamp(row[0])
        if timestamp is None or now is None or timestamp > now:
            continue
        historical_price = _number(row[1])
        points.append(
            {
                "timestamp": timestamp,
                "price_usd": historical_price if historical_price and historical_price > 0 else None,
                "liquidity_usd": _number(row[2]),
                "volume_h1_usd": _number(row[3]),
            }
        )
    points.sort(key=lambda point: point["timestamp"])
    if now is not None:
        points.append(
            {
                "timestamp": now,
                "price_usd": price,
                "liquidity_usd": liquidity,
                "volume_h1_usd": _number(current.get("volume_h1_usd")),
            }
        )

    metrics = {}
    window_gaps = thresholds.get("window_max_gap_minutes", {})
    for key, minutes in WINDOWS_MINUTES.items():
        cutoff = now - timedelta(minutes=minutes) if now else None
        max_gap = float(window_gaps.get(key, min(10.0, minutes / 2)))
        previous = (
            _nearest_prior(points[:-1], cutoff, "price_usd", max_gap)
            if cutoff else None
        )
        selected = [
            point for point in points
            if cutoff is not None and cutoff <= point["timestamp"] <= now
        ]
        covered = bool(
            cutoff is not None
            and _window_is_covered(
                points, "price_usd", cutoff, now, max_gap
            )
        )
        metrics[f"price_return_{key}_pct"] = (
            _return_pct(
                price, previous.get("price_usd") if previous else None
            )
            if covered else None
        )
        volatility, drawdown = (
            _path_metrics(selected, "price_usd")
            if covered else (None, None)
        )
        metrics[f"price_volatility_{key}_pct"] = volatility
        metrics[f"max_drawdown_{key}_pct"] = drawdown

    for suffix, minutes in (("m5", 5), ("h1", 60), ("h6", 360), ("h24", 1440)):
        cutoff = now - timedelta(minutes=minutes) if now else None
        max_gap = float(window_gaps.get(suffix, min(10.0, minutes / 2)))
        previous = (
            _nearest_prior(points[:-1], cutoff, "liquidity_usd", max_gap)
            if cutoff else None
        )
        metrics[f"liquidity_change_{suffix}_pct"] = _return_pct(
            liquidity, previous.get("liquidity_usd") if previous else None
        ) if (
            previous is not None
            and cutoff is not None
            and _window_is_covered(
                points, "liquidity_usd", cutoff, now, max_gap
            )
        ) else None

    market_cap = _number(current.get("market_cap_usd"))
    volume_m5 = _number(current.get("volume_m5_usd"))
    volume_h1 = _number(current.get("volume_h1_usd"))
    volume_h6 = _number(current.get("volume_h6_usd"))
    volume_h24 = _number(current.get("volume_h24_usd"))
    metrics["liquidity_to_market_cap"] = (
        liquidity / market_cap
        if liquidity is not None and market_cap is not None and market_cap > 0
        else None
    )
    metrics["volume_to_market_cap_h24"] = (
        volume_h24 / market_cap
        if volume_h24 is not None and market_cap is not None and market_cap > 0
        else None
    )
    metrics["volume_acceleration_m5_vs_h1"] = (
        volume_m5 / (volume_h1 / 12)
        if volume_m5 is not None and volume_h1 is not None and volume_h1 > 0
        else None
    )
    metrics["volume_acceleration_h1_vs_h6"] = (
        volume_h1 / (volume_h6 / 6)
        if volume_h1 is not None
        and volume_h6 is not None
        and volume_h6 > 0
        else None
    )
    metrics["volume_acceleration_h6_vs_h24"] = (
        volume_h6 / (volume_h24 / 4)
        if volume_h6 is not None
        and volume_h24 is not None
        and volume_h24 > 0
        else None
    )

    previous_h1 = _nearest_prior(
        points[:-1],
        now - timedelta(minutes=60),
        "volume_h1_usd",
        float(window_gaps.get("h1", 10.0)),
    ) if now else None
    prior_h1_volume = previous_h1.get("volume_h1_usd") if previous_h1 else None
    price_return_h1 = metrics["price_return_h1_pct"]
    volume_delta = (
        volume_h1 - prior_h1_volume
        if volume_h1 is not None and prior_h1_volume is not None
        else None
    )
    metrics["price_volume_divergence_h1"] = (
        int(price_return_h1 * volume_delta < 0)
        if price_return_h1 is not None and volume_delta is not None
        and price_return_h1 != 0 and volume_delta != 0
        else None
    )

    jump_threshold = float(
        thresholds.get("abnormal_price_jump_5m_threshold_pct", 50)
    )
    return_m5 = metrics["price_return_m5_pct"]
    metrics["abnormal_price_jump_m5"] = (
        int(abs(return_m5) >= jump_threshold)
        if return_m5 is not None else None
    )

    flat_window = float(thresholds.get("flat_window_minutes", 15))
    flat_threshold = float(thresholds.get("flat_range_threshold_pct", 0.1))
    flat_max_gap = float(
        thresholds.get("flat_window_max_gap_minutes", 5.0)
    )
    flat_points = [
        point for point in points
        if now is not None
        and now - timedelta(minutes=flat_window) <= point["timestamp"] <= now
        and point["price_usd"] is not None
        and point["price_usd"] > 0
    ]
    flat_start = now - timedelta(minutes=flat_window) if now else None
    window_covered = bool(
        flat_start is not None
        and _window_is_covered(
            points, "price_usd", flat_start, now, flat_max_gap
        )
    )
    if not window_covered or len(flat_points) < 3:
        metrics["prolonged_flat_minutes"] = None
    else:
        prices = [point["price_usd"] for point in flat_points]
        range_pct = (max(prices) - min(prices)) / prices[0] * 100
        span_minutes = (
            flat_points[-1]["timestamp"] - flat_points[0]["timestamp"]
        ).total_seconds() / 60
        metrics["prolonged_flat_minutes"] = (
            span_minutes if range_pct <= flat_threshold else 0.0
        )

    return metrics
