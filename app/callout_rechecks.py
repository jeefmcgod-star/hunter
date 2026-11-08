"""Helpers for reevaluating recent market snapshots when gate evidence lands."""


def enqueue_latest_callout_recheck(
    connection, mint, observed_at, *, reason="eligibility_evidence_updated"
):
    """Queue the latest snapshot so new eligibility evidence is used promptly."""
    if not isinstance(mint, str) or not mint.strip():
        return False
    required = {"snapshots", "callout_snapshot_rechecks"}
    available = {
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    if not required.issubset(available):
        return False
    snapshot = connection.execute(
        """SELECT id FROM snapshots
        WHERE mint=? AND found=1
        ORDER BY datetime(ts) DESC,id DESC LIMIT 1""",
        (mint,),
    ).fetchone()
    if snapshot is None:
        return False
    connection.execute(
        """INSERT INTO callout_snapshot_rechecks
        (snapshot_id,mint,reason,created_at,attempts,next_attempt_at,last_error)
        VALUES (?,?,?,?,0,NULL,NULL)
        ON CONFLICT(snapshot_id) DO UPDATE SET
            mint=excluded.mint,reason=excluded.reason,
            created_at=excluded.created_at,attempts=0,
            next_attempt_at=NULL,last_error=NULL""",
        (
            snapshot[0], mint, str(reason)[:100], observed_at,
        ),
    )
    return True
