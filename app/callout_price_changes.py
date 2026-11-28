"""Best-effort, bounded DexScreener enrichment for optional callout fields."""

import json
import logging
import sqlite3
from datetime import datetime, timedelta, timezone

from app.db import DB_PATH, connect, run_write_transaction
from app.solana_tracker_collection import _dexscreener_pool_price_changes

LOGGER = logging.getLogger(__name__)
MAX_ATTEMPTS = 3
RETRY_SECONDS = 30


def process_next_callout_price_change_job(db_path=DB_PATH):
    connection = connect(db_path)
    connection.row_factory = sqlite3.Row
    try:
        now = datetime.now(timezone.utc)
        row = connection.execute(
            """SELECT * FROM callout_price_change_jobs
            WHERE status='queued'
              AND (next_attempt_at IS NULL OR
                   datetime(next_attempt_at)<=datetime(?))
            ORDER BY created_at,snapshot_id LIMIT 1""",
            (now.isoformat(),),
        ).fetchone()
        if row is None:
            return False
        job = dict(row)
        changes, error, _requests = _dexscreener_pool_price_changes(
            job["mint"], job["pair_address"]
        )
        # The frozen eligibility gate requires exact-pool 5m history.
        # An h1 value alone must not complete this enrichment job.
        missing_price = changes.get("m5") is None
        attempts = int(job.get("attempts") or 0) + 1
        pool_created_ms = job.get("pair_created_at_ms")
        pool_age_seconds = None
        if isinstance(pool_created_ms, (int, float)) and pool_created_ms > 0:
            pool_age_seconds = max(
                0.0, now.timestamp() - pool_created_ms / 1000.0
            )
        next_boundary_seconds = None
        if missing_price and pool_age_seconds is not None:
            next_boundary_seconds = next((
                boundary - pool_age_seconds
                for boundary in (5 * 60, 60 * 60)
                if pool_age_seconds < boundary
            ), None)
        terminal = attempts >= MAX_ATTEMPTS or (
            pool_age_seconds is not None and pool_age_seconds >= 60 * 60
        )
        retry = missing_price and not terminal
        next_at = (
            (now + timedelta(seconds=max(
                RETRY_SECONDS,
                next_boundary_seconds + 2
                if next_boundary_seconds is not None else RETRY_SECONDS,
            ))).isoformat()
            if retry else None
        )
        callout = connection.execute(
            """SELECT id,decision_features_json FROM automatic_callouts
            WHERE snapshot_id=?""", (job["snapshot_id"],),
        ).fetchone()

        def persist_result():
            connection.execute(
                """UPDATE callout_price_change_jobs SET status=?,
                attempts=?,next_attempt_at=?,last_error=?,m5_pct=COALESCE(?,m5_pct),
                h1_pct=COALESCE(?,h1_pct),observed_at=? WHERE snapshot_id=?""",
                (
                    "queued" if retry else "complete", attempts, next_at,
                    (error or "price_change_unavailable")[:300]
                    if missing_price else None,
                    changes.get("m5"), changes.get("h1"), now.isoformat(),
                    job["snapshot_id"],
                ),
            )
            if callout is not None:
                try:
                    features = json.loads(
                        callout["decision_features_json"] or "{}"
                    )
                except (TypeError, ValueError):
                    features = {}
                if isinstance(features, dict):
                    metrics = features.get("metrics")
                    metrics = metrics if isinstance(metrics, dict) else {}
                    for window in ("m5", "h1"):
                        if changes.get(window) is not None:
                            metrics[f"price_change_{window}_pct"] = changes[window]
                    features["metrics"] = metrics
                    features["late_price_change_observation"] = {
                        "source": "DexScreener exact pool",
                        "observed_at": now.isoformat(),
                    }
                    connection.execute(
                        """UPDATE automatic_callouts SET
                        decision_features_json=?,price_change_message_updated=0,
                        updated_at=? WHERE id=?""",
                        (
                            json.dumps(features, ensure_ascii=True,
                                       separators=(",", ":")),
                            now.isoformat(), callout["id"],
                        ),
                    )
            if (
                not retry
                and changes.get("m5") is not None
                and error is None
            ):
                from app.callouts import _schedule_callout_snapshot_recheck

                _schedule_callout_snapshot_recheck(
                    connection,
                    job["snapshot_id"],
                    job["mint"],
                    now.isoformat(),
                    reason="exact_pool_price_change_observed",
                )
        run_write_transaction(
            connection, "persist_callout_price_change",
            persist_result, component="callout_price_change",
        )
        LOGGER.info(
            "Optional DexScreener price changes updated mint=%s "
            "snapshot_id=%s m5=%s h1=%s retry=%s",
            job["mint"], job["snapshot_id"], changes.get("m5"),
            changes.get("h1"), retry,
        )
        return True
    finally:
        connection.close()


def get_pending_callout_price_change_message_updates(limit=25, db_path=DB_PATH):
    connection = connect(db_path)
    connection.row_factory = sqlite3.Row
    try:
        return [dict(row) for row in connection.execute(
            """SELECT c.* FROM automatic_callouts c
            WHERE c.delivery_status='sent'
              AND c.discord_message_id IS NOT NULL
              AND c.price_change_message_updated=0
              AND EXISTS (
                  SELECT 1 FROM callout_price_change_jobs j
                  WHERE j.snapshot_id=c.snapshot_id
                  AND j.status IN ('queued','complete')
                  AND j.attempts>0
                  AND (j.m5_pct IS NOT NULL OR j.h1_pct IS NOT NULL)
              )
            ORDER BY c.id LIMIT ?""", (limit,),
        )]
    finally:
        connection.close()


def mark_callout_price_change_message_updated(callout_id, failed=False,
                                               db_path=DB_PATH):
    connection = connect(db_path)
    try:
        run_write_transaction(
            connection, "mark_callout_price_change_message_updated",
            lambda: connection.execute(
                """UPDATE automatic_callouts SET price_change_message_updated=?,
                updated_at=? WHERE id=?""",
                (2 if failed else 1,
                 datetime.now(timezone.utc).isoformat(), callout_id),
            ), component="callout_price_change",
        )
    finally:
        connection.close()
