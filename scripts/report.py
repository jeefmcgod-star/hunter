import os
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env", override=False)

configured_db_path = os.getenv("HUNTER_DB_PATH", "").strip()
DB_PATH = (
    Path(configured_db_path).expanduser()
    if configured_db_path else ROOT / "data" / "hunter.db"
)
if not DB_PATH.is_absolute():
    DB_PATH = ROOT / DB_PATH
DB_URI = f"{DB_PATH.resolve().as_uri()}?mode=ro"


def parse_timestamp(value):
    if not isinstance(value, str) or not value:
        raise ValueError("timestamp must be a non-empty string")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed


def format_ts(value):
    return value if value else "n/a"


def format_share(numerator, denominator):
    return f"{numerator / denominator:.1%} (n={numerator}/{denominator})" if denominator else "n/a (n=0)"


def heartbeat_report(connection, now):
    cutoff = now - timedelta(hours=24)
    cutoff_hour = now - timedelta(hours=1)
    heartbeat_rows = connection.execute(
        """SELECT ts, dex_429_count, dex_error_count, dex_empty_batches,
                  http_429_count
        FROM heartbeats WHERE ts IS NOT NULL ORDER BY ts, rowid"""
    ).fetchall()
    timestamped_rows = [
        (parse_timestamp(row[0]), row) for row in heartbeat_rows
    ]
    timestamps = [timestamp for timestamp, _ in timestamped_rows]
    recorded_seconds = 0.0
    lost_seconds = 0.0
    largest_gap = 0.0
    for previous, current in zip(timestamps, timestamps[1:]):
        gap = (current - previous).total_seconds()
        if gap <= 0 or current <= cutoff or previous >= now:
            continue
        overlap = (min(current, now) - max(previous, cutoff)).total_seconds()
        if gap <= 60:
            recorded_seconds += overlap
        else:
            lost_seconds += overlap
            largest_gap = max(largest_gap, gap)

    counters = [0, 0, 0, 0]
    recent_counters = [0, 0]
    has_batch_observations = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' "
        "AND name='dexscreener_batch_observations'"
    ).fetchone() is not None
    for timestamp, row in timestamped_rows:
        if cutoff <= timestamp <= now:
            if not has_batch_observations:
                for index, column_index in enumerate((1, 2, 3)):
                    counters[index] += row[column_index] or 0
            counters[3] += row[4] or 0
        if cutoff_hour <= timestamp <= now:
            if not has_batch_observations:
                recent_counters[0] += row[1] or 0
            recent_counters[1] += row[4] or 0

    if has_batch_observations:
        batch_rows = connection.execute(
            "SELECT fetched_at,http_status,outcome "
            "FROM dexscreener_batch_observations "
            "WHERE datetime(fetched_at)>=datetime(?) "
            "AND datetime(fetched_at)<=datetime(?)",
            (cutoff.isoformat(), now.isoformat()),
        ).fetchall()
        for fetched_at, status, outcome in batch_rows:
            timestamp = parse_timestamp(fetched_at)
            if cutoff <= timestamp <= now:
                if status == 429:
                    counters[0] += 1
                elif outcome in {"request_failure", "invalid_response"}:
                    counters[1] += 1
                elif outcome == "success_empty":
                    counters[2] += 1
            if cutoff_hour <= timestamp <= now and status == 429:
                recent_counters[0] += 1
    return {
        "newest": max(timestamps).isoformat() if timestamps else None,
        "recorded_hours": recorded_seconds / 3600,
        "lost_hours": lost_seconds / 3600,
        "largest_gap": largest_gap,
        "counters": counters,
        "recent_counters": recent_counters,
    }


def snapshot_report(connection, now):
    cutoff = now - timedelta(hours=1)
    recent_rows = connection.execute(
        "SELECT ts, found, liquidity_usd FROM snapshots WHERE ts IS NOT NULL"
    ).fetchall()
    recent = [
        (ts, found, liquidity)
        for ts, found, liquidity in recent_rows
        if cutoff <= parse_timestamp(ts) <= now
    ]
    found_zero = sum(found == 0 for _, found, _ in recent)
    found_one = sum(found == 1 for _, found, _ in recent)
    pool_snapshots = sum(
        found == 1 and liquidity is not None for _, found, liquidity in recent
    )

    new_candidates = sum(
        cutoff <= parse_timestamp(row[0]) <= now
        for row in connection.execute(
            "SELECT first_seen_at FROM candidates WHERE first_seen_at IS NOT NULL"
        )
    )

    return found_zero, found_one, new_candidates, pool_snapshots


def rugcheck_report(connection):
    exists = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='token_checks'"
    ).fetchone()
    if not exists:
        return None
    summary = connection.execute(
        """SELECT COUNT(*),
                  SUM(CASE WHEN checked_at >= datetime('now', '-24 hours') THEN 1 ELSE 0 END),
                  SUM(CASE WHEN http_status = 200 THEN 1 ELSE 0 END),
                  MAX(checked_at)
        FROM token_checks"""
    ).fetchone()
    security_exists = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='security_observations'"
    ).fetchone()
    valid_summary = None
    if security_exists:
        security_columns = {
            row[1] for row in connection.execute(
                "PRAGMA table_info(security_observations)"
            )
        }
        if {
            "report_parse_status", "report_semantic_status",
            "report_freshness_status", "report_json"
        }.issubset(security_columns):
            valid_summary = connection.execute(
                """SELECT COUNT(*),
                          AVG(tc.danger_risk_count),
                          SUM(CASE WHEN tc.rugged = 1 THEN 1 ELSE 0 END),
                          SUM(CASE WHEN tc.rugged IS NOT NULL THEN 1 ELSE 0 END),
                          AVG(tc.top1_nonpool_pct),
                          SUM(CASE WHEN tc.top1_nonpool_pct IS NOT NULL THEN 1 ELSE 0 END)
                FROM token_checks AS tc
                JOIN security_observations AS so
                  ON so.snapshot_id = tc.snapshot_id
                WHERE tc.http_status = 200
                  AND so.http_status = 200
                  AND so.report_parse_status = 'valid'
                  AND so.report_semantic_status = 'valid'
                  AND so.report_freshness_status NOT IN ('invalid','future')
                  AND so.report_json IS NOT NULL"""
            ).fetchone()
    valid_parsed = valid_summary[0] if valid_summary is not None else None
    derived_metrics = (
        tuple(valid_summary[1:]) if valid_summary is not None
        else (None, None, None, None, None)
    )
    return (
        summary[0], summary[1], summary[2], valid_parsed, summary[3],
        *derived_metrics,
    )


def main():
    now = datetime.now(timezone.utc)
    connection = sqlite3.connect(DB_URI, uri=True, timeout=30)
    try:
        connection.execute("PRAGMA busy_timeout = 30000")
        connection.execute("BEGIN")
        newest_snapshot = connection.execute(
            "SELECT ts FROM snapshots WHERE ts IS NOT NULL ORDER BY ts DESC, id DESC LIMIT 1"
        ).fetchone()
        newest_snapshot_ts = newest_snapshot[0] if newest_snapshot else None
        snapshot_age = (
            (now - parse_timestamp(newest_snapshot_ts)).total_seconds()
            if newest_snapshot_ts
            else None
        )
        heartbeat = heartbeat_report(connection, now)
        found_zero, found_one, new_candidates, pool_snapshots = snapshot_report(
            connection, now
        )

        print("HEALTH")
        print(
            f"  newest snapshot: {format_ts(newest_snapshot_ts)} "
            f"({snapshot_age:.0f}s ago)" if snapshot_age is not None
            else "  newest snapshot: n/a"
        )
        print(f"  newest heartbeat: {format_ts(heartbeat['newest'])}")
        dex_429, dex_errors, empty_batches, http_429 = heartbeat["counters"]
        print(
            f"  last 24h: recorded={heartbeat['recorded_hours']:.2f}h, "
            f"lost={heartbeat['lost_hours']:.2f}h, "
            f"largest_gap={heartbeat['largest_gap']:.0f}s, "
            f"dex_429={dex_429}, dex_errors={dex_errors}, "
            f"dex_empty_successes={empty_batches}, http_429={http_429}"
        )
        print(f"  snapshots last hour: found=0 {found_zero}, found=1 {found_one}")

        print("DATA (last hour)")
        print(
            f"  new candidates={new_candidates}, pool snapshots={pool_snapshots}"
        )

        print("RUGCHECK")
        rugcheck = rugcheck_report(connection)
        if rugcheck is None:
            print("  token_checks table unavailable")
        else:
            (
                total,
                last_24h,
                http_200,
                valid_parsed,
                newest_checked,
                average_danger,
                rugged_count,
                rugged_sample,
                average_top1,
                top1_sample,
            ) = rugcheck
            print(
                f"  rows={total}, last 24h={last_24h or 0}, "
                f"http 200={format_share(http_200 or 0, total)}, "
                f"valid parsed={format_share(valid_parsed, total) if valid_parsed is not None else 'unknown (no parse-status history)'}"
            )
            print(
                f"  newest checked_at={format_ts(newest_checked)}, "
                f"avg RugCheck provider-labeled danger count={average_danger if average_danger is not None else 'n/a'}, "
                f"rugged=1 {format_share(rugged_count or 0, rugged_sample or 0)}, "
                f"avg top1_nonpool_pct="
                f"{f'{average_top1:.2f}% (n={top1_sample})' if average_top1 is not None else 'n/a (n=0)'}"
            )

        callout_table = connection.execute(
            """SELECT 1 FROM sqlite_master
            WHERE type='table' AND name='automatic_callouts'"""
        ).fetchone()
        if callout_table:
            print("CALLOUTS")
            for status, count in connection.execute(
                """SELECT outcome_status,COUNT(*)
                FROM automatic_callouts GROUP BY outcome_status
                ORDER BY outcome_status"""
            ):
                print(f"  {status}={count}")

        reasons = []
        if snapshot_age is None or snapshot_age >= 180 or snapshot_age < 0:
            reasons.append(
                "no snapshot" if snapshot_age is None else f"snapshot age {snapshot_age:.0f}s"
            )
        recent_dex_429, recent_http_429 = heartbeat["recent_counters"]
        if recent_dex_429:
            reasons.append(f"Dex 429s={recent_dex_429} in last hour")
        if recent_http_429:
            reasons.append(f"HTTP 429s={recent_http_429} in last hour")
        print(f"STATUS: {'CHECK — ' + '; '.join(reasons) if reasons else 'OK'}")
    finally:
        connection.close()


if __name__ == "__main__":
    main()
