"""Time-based schedule for post-migration market thresholds."""

from copy import deepcopy
from datetime import datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


LOW_VOLUME_WINDOW_MINIMUM = 0.01
DEFAULT_VOLUME_MINIMUM = 0.01


def apply_volume_schedule(rule, now=None):
    """Apply the configured volume-to-market-cap threshold by local time."""
    if now is None:
        now = datetime.now(timezone.utc)
    elif now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    schedule = rule.get("volume_threshold_schedule")
    schedule = schedule if isinstance(schedule, dict) else {}
    timezone_name = schedule.get("timezone", "Asia/Kolkata")
    try:
        schedule_timezone = ZoneInfo(timezone_name)
    except ZoneInfoNotFoundError:
        if timezone_name not in {"Asia/Kolkata", "Asia/Calcutta"}:
            raise
        # IST is fixed at UTC+05:30 and has no daylight-saving changes.
        schedule_timezone = timezone(timedelta(hours=5, minutes=30), name="IST")
    start = time.fromisoformat(schedule.get("start", "09:00"))
    end = time.fromisoformat(schedule.get("end", "23:00"))
    local_time = now.astimezone(schedule_timezone).time().replace(tzinfo=None)
    low_window_active = (
        start <= local_time < end
    )
    minimum = None
    scheduled_rule = deepcopy(rule)
    for condition in scheduled_rule.get("conditions", []):
        if (
            condition.get("field") == "volume_to_market_cap_h24"
            and condition.get("op") == ">="
        ):
            if not any(
                key in schedule
                for key in ("minimum_during_window", "minimum_outside_window")
            ):
                minimum = float(condition.get("value"))
                continue
            low_minimum = float(
                schedule.get("minimum_during_window", LOW_VOLUME_WINDOW_MINIMUM)
            )
            outside_minimum = float(
                schedule.get("minimum_outside_window", DEFAULT_VOLUME_MINIMUM)
            )
            minimum = (
                low_minimum if low_window_active else outside_minimum
            )
            condition["value"] = minimum
    conditions_text = " AND ".join(
        f"{item.get('field')}{item.get('op')}{item.get('value')}"
        for item in scheduled_rule.get("conditions", [])
    )
    label = rule.get("metric_set_label")
    prefix = f"{label} " if isinstance(label, str) and label else ""
    scheduled_rule["name"] = f"{prefix}pool {conditions_text}"
    scheduled_rule["volume_threshold_schedule"] = {
        **schedule,
        "active_minimum": minimum,
        "low_window_active": low_window_active,
    }
    return scheduled_rule
