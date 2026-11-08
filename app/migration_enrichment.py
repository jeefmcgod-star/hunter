"""Durable stage timing and retry state for migrated-token enrichment."""

from datetime import datetime, timedelta, timezone

from app.db import run_write_transaction


# Holder data is migration-triggered. Three bounded requests are enough to
# allow RugCheck time to index the mint without repeatedly charging/hammering
# the endpoint for a token whose report is not available.
MAX_MIGRATION_HOLDER_ATTEMPTS = 3


STAGE_FIELDS = {
    "dex": (
        "dex_attempt_count", "dex_status", "dex_first_request_at",
        "dex_pair_available_at", "dex_next_attempt_at", "dex_last_error",
    ),
    "fee": (
        "fee_attempt_count", "fee_status", "fee_first_request_at",
        "fee_data_received_at", "fee_next_attempt_at", "fee_last_error",
    ),
    "holder": (
        "holder_attempt_count", "holder_status", "holder_first_request_at",
        "holder_data_received_at", "holder_next_attempt_at", "holder_last_error",
    ),
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def _latest_event_id(connection, mint):
    row = connection.execute(
        """SELECT event_id FROM migration_enrichment_jobs
        WHERE mint=? ORDER BY datetime(event_received_at) DESC,event_id DESC
        LIMIT 1""",
        (mint,),
    ).fetchone()
    return row[0] if row is not None else None


def record_stage_request(connection, mint, stage, requested_at=None, *, event_id=None):
    fields = STAGE_FIELDS.get(stage)
    if fields is None:
        raise ValueError(f"Unknown migration enrichment stage: {stage!r}")
    event_id = event_id or _latest_event_id(connection, mint)
    if event_id is None:
        return False
    attempts, status, first_request, _available, _next, _error = fields
    timestamp = requested_at or utc_now()

    def persist():
        cursor = connection.execute(
            f"""UPDATE migration_enrichment_jobs
            SET {attempts}={attempts}+1,{status}='pending',
                {first_request}=COALESCE({first_request},?),updated_at=?
            WHERE event_id=?""",
            (timestamp, timestamp, event_id),
        )
        return cursor.rowcount

    changed, _ = run_write_transaction(
        connection, f"record_migration_{stage}_request", persist,
        component="migration_enrichment",
    )
    return bool(changed)


def record_stage_result(
    connection, mint, stage, *, succeeded, received_at=None,
    retry_at=None, error=None, event_id=None,
):
    fields = STAGE_FIELDS.get(stage)
    if fields is None:
        raise ValueError(f"Unknown migration enrichment stage: {stage!r}")
    event_id = event_id or _latest_event_id(connection, mint)
    if event_id is None:
        return False
    _attempts, status, _first_request, available, next_attempt, last_error = fields
    timestamp = received_at or utc_now()
    stage_status = "complete" if succeeded else "pending"
    available_value = timestamp if succeeded else None
    next_value = None if succeeded else retry_at
    error_value = None if succeeded else str(error or "provider_data_unavailable")[:500]

    def persist():
        cursor = connection.execute(
            f"""UPDATE migration_enrichment_jobs
            SET {status}=?,
                {available}=COALESCE({available},?),
                {next_attempt}=?,{last_error}=?,updated_at=?
            WHERE event_id=?""",
            (
                stage_status, available_value, next_value, error_value,
                timestamp, event_id,
            ),
        )
        return cursor.rowcount

    changed, _ = run_write_transaction(
        connection, f"record_migration_{stage}_result", persist,
        component="migration_enrichment",
    )
    return bool(changed)


def stage_retry_at(attempt, *, base_seconds=15, maximum_seconds=300):
    attempt = max(1, int(attempt))
    delay = min(maximum_seconds, base_seconds * (2 ** min(attempt - 1, 10)))
    return (datetime.now(timezone.utc) + timedelta(seconds=delay)).isoformat()


def record_eligibility_evaluation(connection, mint, evaluated_at=None):
    timestamp = evaluated_at or utc_now()

    def persist():
        return connection.execute(
            """UPDATE migration_enrichment_jobs
            SET eligibility_evaluated_at=?,
                eligibility_evaluation_count=eligibility_evaluation_count+1,
                updated_at=?
            WHERE event_id=(SELECT event_id FROM migration_enrichment_jobs
                WHERE mint=? ORDER BY datetime(event_received_at) DESC,event_id DESC
                LIMIT 1)""",
            (timestamp, timestamp, mint),
        ).rowcount

    changed, _ = run_write_transaction(
        connection, "record_migration_eligibility_evaluation", persist,
        component="migration_enrichment",
    )
    return bool(changed)


def record_callout_delivery(connection, mint, delivered_at=None):
    timestamp = delivered_at or utc_now()

    def persist():
        return connection.execute(
            """UPDATE migration_enrichment_jobs
            SET callout_delivered_at=?,updated_at=?
            WHERE event_id=(SELECT event_id FROM migration_enrichment_jobs
                WHERE mint=? ORDER BY datetime(event_received_at) DESC,event_id DESC
                LIMIT 1)""",
            (timestamp, timestamp, mint),
        ).rowcount

    changed, _ = run_write_transaction(
        connection, "record_migration_callout_delivery", persist,
        component="migration_enrichment",
    )
    return bool(changed)
