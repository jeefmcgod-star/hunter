"""Point-in-time supervised regression in shadow mode."""

import json
import logging
import math
from collections import Counter
from datetime import datetime, timedelta, timezone

import numpy as np

from app.db import run_write_transaction


LOGGER = logging.getLogger(__name__)
HORIZON_MINUTES = 24 * 60
MAX_OUTCOME_GAP_MINUTES = 10
ENTRY_SLIPPAGE_PCT = 3.0
FEATURE_SCHEMA_VERSION = "snapshot-ridge-v3"
RIDGE_ALPHA = 10.0
MIN_TRAIN_ROWS = 100
MIN_TRAIN_MINTS = 40
MIN_VALIDATION_ROWS = 25
MIN_VALIDATION_MINTS = 10
BACKFILL_BATCH_SIZE = 250
OUTCOME_BATCH_SIZE = 100
RETRAIN_MIN_NEW_OUTCOMES = 25

FEATURE_COLUMNS = (
    "mcap",
    "market_cap_usd",
    "fdv_usd",
    "price_usd",
    "liquidity_usd",
    "volume_m5_usd",
    "volume_h1_usd",
    "volume_h6_usd",
    "volume_h24_usd",
    "price_change_m5_pct",
    "price_change_h1_pct",
    "price_change_h6_pct",
    "price_change_h24_pct",
    "buys_m5",
    "sells_m5",
    "buys_h1",
    "sells_h1",
    "buys_h6",
    "sells_h6",
    "buys_h24",
    "sells_h24",
    "txns_m5",
    "txns_h1",
    "txns_h6",
    "txns_h24",
    "liquidity_to_market_cap",
    "liquidity_change_m5_pct",
    "liquidity_change_h1_pct",
    "volume_acceleration_h1_vs_h6",
    "volume_acceleration_h6_vs_h24",
    "pool_age_minutes",
    "price_return_m5_pct",
    "price_return_h1_pct",
    "price_volatility_m5_pct",
    "price_volatility_h1_pct",
    "max_drawdown_m5_pct",
    "max_drawdown_h1_pct",
    "volume_acceleration_m5_vs_h1",
    "volume_to_market_cap_h24",
    "price_volume_divergence_h1",
    "abnormal_price_jump_m5",
    "prolonged_flat_minutes",
)
LOG_FEATURES = frozenset({
    "mcap", "market_cap_usd", "fdv_usd", "price_usd", "liquidity_usd",
    "volume_m5_usd", "volume_h1_usd", "volume_h6_usd", "volume_h24_usd",
    "buys_m5", "sells_m5", "buys_h1", "sells_h1", "buys_h6", "sells_h6",
    "buys_h24", "sells_h24", "txns_m5", "txns_h1", "txns_h6", "txns_h24",
    "pool_age_minutes", "prolonged_flat_minutes",
})
TARGETS = ("max_upside_pct", "max_drawdown_pct")


def _now():
    return datetime.now(timezone.utc).isoformat()


def _parse_time(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(timezone.utc)


def _number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    value = float(value)
    return value if math.isfinite(value) else None


def _feature_values(row):
    values = {}
    for name in FEATURE_COLUMNS:
        value = _number(row[name])
        if value is not None and name in LOG_FEATURES:
            if value < 0:
                value = None
            else:
                value = math.log1p(value)
        values[name] = value
    return values


def _features_json(row):
    return json.dumps(
        {
            "schema_version": FEATURE_SCHEMA_VERSION,
            "values": _feature_values(row),
        },
        ensure_ascii=True,
        separators=(",", ":"),
        allow_nan=False,
    )


def _read_decision_snapshot(connection, snapshot_id):
    fields = ", ".join(f's."{field}"' for field in FEATURE_COLUMNS)
    return connection.execute(
        f"""SELECT s.id,s.mint,s.ts,s.found,s.pair_address,
                   s.market_cap_usd,s.market_source_ts,s.market_data_status,
                   d.stage,d.decision_status,{fields}
            FROM snapshots s
            JOIN callout_eligibility_decisions d ON d.snapshot_id=s.id
            WHERE s.id=?""",
        (snapshot_id,),
    ).fetchone()


def _store_decision(connection, row, capture_source, created_at):
    if row is None or row["decision_status"] != "ELIGIBLE":
        return False, False
    features = _features_json(row)
    cursor = connection.execute(
        """INSERT OR IGNORE INTO ml_candidate_evaluations
        (snapshot_id,mint,decision_ts,stage,feature_schema_version,
         features_json,capture_source,eligibility_status,created_at)
        VALUES (?,?,?,?,?,?,?,?,?)""",
        (
            row["id"], row["mint"], row["ts"], row["stage"],
            FEATURE_SCHEMA_VERSION, features, capture_source,
            row["decision_status"], created_at,
        ),
    )
    if cursor.rowcount != 1:
        existing = connection.execute(
            """SELECT feature_schema_version FROM ml_candidate_evaluations
            WHERE snapshot_id=?""",
            (row["id"],),
        ).fetchone()
        if (
            existing is not None
            and existing["feature_schema_version"] != FEATURE_SCHEMA_VERSION
        ):
            connection.execute(
                """UPDATE ml_candidate_evaluations
                SET feature_schema_version=?,features_json=?
                WHERE snapshot_id=?""",
                (FEATURE_SCHEMA_VERSION, features, row["id"]),
            )
            return True, False
        return False, False
    entry = _number(row["market_cap_usd"])
    source_time = _parse_time(row["market_source_ts"])
    decision_time = _parse_time(row["ts"])
    invalid_reason = None
    if row["found"] != 1:
        invalid_reason = "snapshot_not_found"
    elif not row["pair_address"]:
        invalid_reason = "pair_address_missing"
    elif entry is None or entry <= 0:
        invalid_reason = "entry_market_cap_missing_or_invalid"
    elif source_time is None or decision_time is None:
        invalid_reason = "market_source_timestamp_invalid"
    elif source_time > decision_time:
        invalid_reason = "market_source_timestamp_after_decision"
    elif row["market_data_status"] != "complete":
        invalid_reason = "entry_market_data_incomplete"
    connection.execute(
        """INSERT OR IGNORE INTO ml_candidate_outcomes
        (snapshot_id,horizon_minutes,outcome_status,outcome_basis,
         entry_market_cap,entry_market_cap_with_slippage,
         outcome_start_ts,outcome_end_ts,coverage_json,updated_at)
        VALUES (?,?, ?, 'market_cap', ?, ?, ?, ?, ?, ?)""",
        (
            row["id"], HORIZON_MINUTES,
            "insufficient_coverage" if invalid_reason else "pending",
            entry,
            entry * (1 + ENTRY_SLIPPAGE_PCT / 100)
            if entry is not None and entry > 0 else None,
            row["ts"],
            (
                (decision_time + timedelta(minutes=HORIZON_MINUTES)).isoformat()
                if decision_time is not None else None
            ),
            json.dumps(
                {"reason": invalid_reason} if invalid_reason else {},
                separators=(",", ":"),
            ),
            created_at,
        ),
    )
    return True, True


def _model_matrix(features, model):
    names = model["feature_names"]
    raw = np.asarray(
        [[_number(item.get(name)) for name in names] for item in features],
        dtype=float,
    )
    missing = ~np.isfinite(raw)
    medians = np.asarray(model["medians"], dtype=float)
    raw[missing] = np.broadcast_to(medians, raw.shape)[missing]
    matrix = np.concatenate((raw, missing.astype(float)), axis=1)
    means = np.asarray(model["means"], dtype=float)
    scales = np.asarray(model["scales"], dtype=float)
    return (matrix - means) / scales


def _predict(model_json, values):
    model = json.loads(model_json)
    if (
        model.get("feature_schema_version") != FEATURE_SCHEMA_VERSION
        or model.get("feature_names") != list(FEATURE_COLUMNS)
    ):
        raise ValueError("Stored regression model has an incompatible feature schema.")
    matrix = _model_matrix([values], model)
    coefficients = np.asarray(model["coefficients"], dtype=float)
    return float((matrix @ coefficients)[0] + model["intercept"])


def capture_eligible_decision(connection, snapshot_id, *, capture_source="live"):
    """Persist immutable snapshot-only features and a point-in-time prediction."""
    row = _read_decision_snapshot(connection, snapshot_id)
    if row is None or row["decision_status"] != "ELIGIBLE":
        return False
    now = _now()
    stored, is_new = _store_decision(
        connection, row, capture_source, now
    )
    if not stored or capture_source != "live" or not is_new:
        return stored
    values = _feature_values(row)
    for target in TARGETS:
        model = connection.execute(
            """SELECT id,data_cutoff_ts,model_json FROM ml_model_runs
            WHERE target=? AND status='active_shadow'
              AND data_cutoff_ts<=? AND model_json IS NOT NULL
            ORDER BY data_cutoff_ts DESC,created_at DESC,id DESC LIMIT 1""",
            (target, row["ts"]),
        ).fetchone()
        if model is None:
            continue
        prediction = _predict(model["model_json"], values)
        connection.execute(
            """INSERT OR IGNORE INTO ml_shadow_predictions
            (snapshot_id,model_run_id,target,decision_ts,predicted_pct,mode,created_at)
            VALUES (?,?,?,?,?,'shadow',?)""",
            (
                snapshot_id, model["id"], target, row["ts"],
                prediction, now,
            ),
        )
    return True


def _backfill_decisions(connection):
    fields = ", ".join(f's."{field}"' for field in FEATURE_COLUMNS)
    rows = connection.execute(
        f"""SELECT s.id,s.mint,s.ts,s.found,s.pair_address,
                   s.market_cap_usd,s.market_source_ts,s.market_data_status,
                   d.stage,d.decision_status,{fields}
            FROM callout_eligibility_decisions d
            JOIN snapshots s ON s.id=d.snapshot_id
            LEFT JOIN ml_candidate_evaluations e ON e.snapshot_id=d.snapshot_id
            WHERE d.decision_status='ELIGIBLE'
              AND (e.snapshot_id IS NULL
                   OR e.feature_schema_version!=?)
            ORDER BY s.id LIMIT ?""",
        (FEATURE_SCHEMA_VERSION, BACKFILL_BATCH_SIZE),
    ).fetchall()
    if not rows:
        return 0
    created_at = _now()
    created, _ = run_write_transaction(
        connection,
        "backfill_ml_eligible_decisions",
        lambda: sum(
            int(_store_decision(
                connection, row, "historical_backfill", created_at
            )[0])
            for row in rows
        ),
        component="ml_pipeline",
    )
    return created


def _outcome_for_decision(connection, row, now):
    start = _parse_time(row["decision_ts"])
    if start is None or row["entry_market_cap"] is None:
        return None
    end = start + timedelta(minutes=HORIZON_MINUTES)
    if now < end:
        return None
    observations = connection.execute(
        """SELECT id,ts,market_source_ts,market_data_status,market_cap_usd
        FROM snapshots
        WHERE mint=? AND pair_address=? AND found=1
          AND ts>? AND ts<=? AND market_cap_usd>0
        ORDER BY ts,id""",
        (
            row["mint"], row["pair_address"], row["decision_ts"],
            end.isoformat(),
        ),
    ).fetchall()
    valid = []
    for observation in observations:
        observed = _parse_time(observation["ts"])
        source = _parse_time(observation["market_source_ts"])
        market_cap = _number(observation["market_cap_usd"])
        if (
            observed is None or source is None or market_cap is None
            or source < start or source > observed
            or observation["market_data_status"] != "complete"
        ):
            continue
        valid.append((observed, market_cap))
    gaps = [
        (right[0] - left[0]).total_seconds() / 60
        for left, right in zip([(start, None), *valid], valid)
    ]
    gaps.append(
        (end - valid[-1][0]).total_seconds() / 60 if valid else math.inf
    )
    maximum_gap = max(gaps, default=math.inf)
    coverage = {
        "valid_observations": len(valid),
        "maximum_gap_minutes": (
            maximum_gap if math.isfinite(maximum_gap) else None
        ),
        "required_max_gap_minutes": MAX_OUTCOME_GAP_MINUTES,
        "entry_slippage_pct": ENTRY_SLIPPAGE_PCT,
        "pair_address": row["pair_address"],
        "source": "snapshots.market_cap_usd",
    }
    if not valid or maximum_gap > MAX_OUTCOME_GAP_MINUTES:
        coverage["reason"] = (
            "no_valid_market_cap_observations" if not valid
            else "market_cap_observation_gap_exceeded"
        )
        return (
            "insufficient_coverage", None, None, None, None,
            valid[-1][0].isoformat() if valid else None,
            json.dumps(coverage, separators=(",", ":"), allow_nan=False),
        )
    entry = float(row["entry_market_cap_with_slippage"])
    future_caps = [item[1] for item in valid]
    peak, trough = max(future_caps), min(future_caps)
    return (
        "matured",
        peak,
        trough,
        (peak / entry - 1) * 100,
        (trough / entry - 1) * 100,
        valid[-1][0].isoformat(),
        json.dumps(coverage, separators=(",", ":"), allow_nan=False),
    )


def _refresh_outcomes(connection, now):
    rows = connection.execute(
        """SELECT e.snapshot_id,e.mint,e.decision_ts,s.pair_address,
                  o.entry_market_cap,o.entry_market_cap_with_slippage
        FROM ml_candidate_outcomes o
        JOIN ml_candidate_evaluations e ON e.snapshot_id=o.snapshot_id
        JOIN snapshots s ON s.id=e.snapshot_id
        WHERE o.horizon_minutes=? AND o.outcome_status='pending'
        ORDER BY e.decision_ts LIMIT ?""",
        (HORIZON_MINUTES, OUTCOME_BATCH_SIZE),
    ).fetchall()
    updates = []
    for row in rows:
        result = _outcome_for_decision(connection, row, now)
        if result is None:
            continue
        status, peak, trough, upside, drawdown, observed_end, coverage = result
        updates.append((
            status, peak, trough, upside, drawdown, observed_end,
            coverage, _now(), row["snapshot_id"], HORIZON_MINUTES,
        ))
    if not updates:
        return 0
    run_write_transaction(
        connection,
        "refresh_ml_candidate_outcomes",
        lambda: connection.executemany(
            """UPDATE ml_candidate_outcomes
            SET outcome_status=?,observed_peak_value=?,observed_trough_value=?,
                max_upside_pct=?,max_drawdown_pct=?,observed_end_ts=?,
                coverage_json=?,updated_at=?
            WHERE snapshot_id=? AND horizon_minutes=? AND outcome_status='pending'""",
            updates,
        ),
        component="ml_pipeline",
    )
    return len(updates)


def _encoded_feature(row):
    decoded = json.loads(row["features_json"])
    if (
        decoded.get("schema_version") != FEATURE_SCHEMA_VERSION
        or not isinstance(decoded.get("values"), dict)
    ):
        raise ValueError(
            f"Incompatible ML feature row for snapshot_id={row['snapshot_id']}."
        )
    return decoded["values"]


def _split_training_rows(rows):
    first_decision = {}
    for row in rows:
        first_decision[row["mint"]] = min(
            first_decision.get(row["mint"], row["decision_ts"]),
            row["decision_ts"],
        )
    ordered_mints = sorted(first_decision, key=lambda mint: first_decision[mint])
    train_mint_count = int(len(ordered_mints) * 0.8)
    if train_mint_count <= 0 or train_mint_count >= len(ordered_mints):
        return [], [], None
    train_mints = set(ordered_mints[:train_mint_count])
    validation_mints = set(ordered_mints[train_mint_count:])
    cutoff = min(first_decision[mint] for mint in validation_mints)
    train = [
        row for row in rows
        if row["mint"] in train_mints and row["outcome_end_ts"] <= cutoff
    ]
    validation = [
        row for row in rows
        if row["mint"] in validation_mints and row["decision_ts"] >= cutoff
    ]
    return train, validation, cutoff


def _fit_ridge(train_rows, validation_rows, target):
    train_features = [_encoded_feature(row) for row in train_rows]
    validation_features = [_encoded_feature(row) for row in validation_rows]
    names = list(FEATURE_COLUMNS)
    raw = np.asarray(
        [[_number(item.get(name)) for name in names] for item in train_features],
        dtype=float,
    )
    missing = ~np.isfinite(raw)
    medians = np.zeros(raw.shape[1], dtype=float)
    for column in range(raw.shape[1]):
        present = raw[~missing[:, column], column]
        medians[column] = float(np.median(present)) if present.size else 0.0
    raw[missing] = np.broadcast_to(medians, raw.shape)[missing]
    matrix = np.concatenate((raw, missing.astype(float)), axis=1)
    weights_by_mint = Counter(row["mint"] for row in train_rows)
    weights = np.asarray(
        [1.0 / weights_by_mint[row["mint"]] for row in train_rows],
        dtype=float,
    )
    weights /= weights.mean()
    weight_total = float(weights.sum())
    means = np.sum(matrix * weights[:, None], axis=0) / weight_total
    scales = np.sqrt(
        np.sum(((matrix - means) ** 2) * weights[:, None], axis=0)
        / weight_total
    )
    scales[~np.isfinite(scales) | (scales < 1e-12)] = 1.0
    standardized = (matrix - means) / scales
    targets = np.asarray([row[target] for row in train_rows], dtype=float)
    target_mean = float(np.sum(targets * weights) / weight_total)
    centered_targets = targets - target_mean
    weighted_x = standardized * np.sqrt(weights[:, None])
    weighted_y = centered_targets * np.sqrt(weights)
    gram = weighted_x.T @ weighted_x
    gram.flat[:: gram.shape[0] + 1] += RIDGE_ALPHA
    coefficients = np.linalg.solve(gram, weighted_x.T @ weighted_y)

    model = {
        "feature_schema_version": FEATURE_SCHEMA_VERSION,
        "feature_names": names,
        "medians": medians.tolist(),
        "means": means.tolist(),
        "scales": scales.tolist(),
        "coefficients": coefficients.tolist(),
        "intercept": target_mean,
        "alpha": RIDGE_ALPHA,
    }
    validation_matrix = _model_matrix(validation_features, model)
    validation_targets = np.asarray(
        [row[target] for row in validation_rows], dtype=float
    )
    predictions = validation_matrix @ coefficients + target_mean
    train_mint_targets = {}
    for row in train_rows:
        train_mint_targets.setdefault(row["mint"], []).append(row[target])
    baseline = float(np.median([
        np.mean(values) for values in train_mint_targets.values()
    ]))
    residuals = validation_targets - predictions
    base_residuals = validation_targets - baseline
    validation_counts = Counter(row["mint"] for row in validation_rows)
    validation_weights = np.asarray(
        [1.0 / validation_counts[row["mint"]] for row in validation_rows],
        dtype=float,
    )
    validation_weights /= validation_weights.sum()
    validation_mean = float(np.sum(validation_targets * validation_weights))
    denominator = float(np.sum(
        (validation_targets - validation_mean) ** 2 * validation_weights
    ))
    metrics = {
        "mae": float(np.sum(np.abs(residuals) * validation_weights)),
        "rmse": float(np.sqrt(np.sum(residuals ** 2 * validation_weights))),
        "r2": (
            1 - float(np.sum(residuals ** 2 * validation_weights)) / denominator
            if denominator > 0 else None
        ),
        "baseline_median_mae": float(
            np.sum(np.abs(base_residuals) * validation_weights)
        ),
        "validation_rows": len(validation_rows),
        "validation_mints": len({row["mint"] for row in validation_rows}),
    }
    return model, metrics


def _train_if_ready(connection, now):
    matured_count = connection.execute(
        """SELECT COUNT(*) FROM ml_candidate_outcomes
        WHERE horizon_minutes=? AND outcome_status='matured'""",
        (HORIZON_MINUTES,),
    ).fetchone()[0]
    matured_mints = connection.execute(
        """SELECT COUNT(DISTINCT e.mint)
        FROM ml_candidate_outcomes o
        JOIN ml_candidate_evaluations e ON e.snapshot_id=o.snapshot_id
        WHERE o.horizon_minutes=? AND o.outcome_status='matured'""",
        (HORIZON_MINUTES,),
    ).fetchone()[0]
    state = connection.execute(
        """SELECT last_trained_outcome_count,last_training_attempt_count
        FROM ml_pipeline_state WHERE id=1"""
    ).fetchone()
    last_count = state["last_training_attempt_count"] if state else 0
    last_successful_count = state["last_trained_outcome_count"] if state else 0
    if (
        matured_count < MIN_TRAIN_ROWS
        or matured_mints < MIN_TRAIN_MINTS
        or matured_count - last_count < RETRAIN_MIN_NEW_OUTCOMES
    ):
        return None
    rows = connection.execute(
        """SELECT e.snapshot_id,e.mint,e.decision_ts,e.features_json,
                  o.outcome_end_ts,o.max_upside_pct,o.max_drawdown_pct
        FROM ml_candidate_outcomes o
        JOIN ml_candidate_evaluations e ON e.snapshot_id=o.snapshot_id
        WHERE o.horizon_minutes=? AND o.outcome_status='matured'
          AND o.max_upside_pct IS NOT NULL AND o.max_drawdown_pct IS NOT NULL
        ORDER BY e.decision_ts,e.snapshot_id""",
        (HORIZON_MINUTES,),
    ).fetchall()
    train_rows, validation_rows, cutoff = _split_training_rows(rows)
    if (
        cutoff is None
        or len(train_rows) < MIN_TRAIN_ROWS
        or len({row["mint"] for row in train_rows}) < MIN_TRAIN_MINTS
        or len(validation_rows) < MIN_VALIDATION_ROWS
        or len({row["mint"] for row in validation_rows}) < MIN_VALIDATION_MINTS
    ):
        reason = "insufficient_chronological_holdout"
        _record_training_attempt(connection, matured_count, now, reason)
        return reason

    trained = []
    try:
        for target in TARGETS:
            model, metrics = _fit_ridge(train_rows, validation_rows, target)
            trained.append((target, model, metrics))
    except (ValueError, np.linalg.LinAlgError, json.JSONDecodeError) as error:
        _record_training_attempt(
            connection, matured_count, now,
            f"model_fit_error:{type(error).__name__}",
        )
        LOGGER.exception("Shadow Ridge training failed.")
        return "model_fit_error"

    max_training_end = max(row["outcome_end_ts"] for row in train_rows)
    accepted = all(
        metrics["mae"] < metrics["baseline_median_mae"]
        for _, _, metrics in trained
    )
    status = "active_shadow" if accepted else "rejected_validation"
    run_time = _now()

    def persist_runs():
        for target, model, metrics in trained:
            connection.execute(
                """INSERT INTO ml_model_runs
                (target,status,mode,algorithm,train_samples,test_samples,
                 training_start_ts,training_end_ts,validation_start_ts,
                 validation_end_ts,data_cutoff_ts,metrics_json,model_json,
                 created_at)
                VALUES (?,?, 'shadow','ridge_regression',?,?,?,?,?,?,?,?,?,?)""",
                (
                    target, status, len(train_rows), len(validation_rows),
                    min(row["decision_ts"] for row in train_rows),
                    max(row["decision_ts"] for row in train_rows),
                    min(row["decision_ts"] for row in validation_rows),
                    max(row["decision_ts"] for row in validation_rows),
                    max_training_end,
                    json.dumps(metrics, separators=(",", ":"), allow_nan=False),
                    json.dumps(model, separators=(",", ":"), allow_nan=False),
                    run_time,
                ),
            )
        connection.execute(
            """INSERT INTO ml_pipeline_state
            (id,last_snapshot_id,last_retrained_at,last_trained_outcome_count,
             updated_at,last_training_attempt_count,last_training_status)
            VALUES (1,0,?,?,?, ?,?)
            ON CONFLICT(id) DO UPDATE SET
                last_retrained_at=excluded.last_retrained_at,
                last_trained_outcome_count=excluded.last_trained_outcome_count,
                updated_at=excluded.updated_at,
                last_training_attempt_count=excluded.last_training_attempt_count,
                last_training_status=excluded.last_training_status""",
            (
                run_time if accepted else None,
                matured_count if accepted else last_successful_count,
                run_time,
                matured_count, status,
            ),
        )

    run_write_transaction(
        connection,
        "persist_ml_shadow_models",
        persist_runs,
        component="ml_pipeline",
    )
    LOGGER.info(
        "Shadow Ridge validation status=%s train_rows=%s train_mints=%s "
        "validation_rows=%s validation_mints=%s data_cutoff=%s",
        status, len(train_rows), len({row["mint"] for row in train_rows}),
        len(validation_rows), len({row["mint"] for row in validation_rows}),
        max_training_end,
    )
    return status


def _record_training_attempt(connection, count, now, status):
    run_write_transaction(
        connection,
        "record_ml_training_attempt",
        lambda: connection.execute(
            """INSERT INTO ml_pipeline_state
            (id,last_snapshot_id,last_retrained_at,last_trained_outcome_count,
             updated_at,last_training_attempt_count,last_training_status)
            VALUES (1,0,NULL,0,?,?,?)
            ON CONFLICT(id) DO UPDATE SET
                updated_at=excluded.updated_at,
                last_training_attempt_count=excluded.last_training_attempt_count,
                last_training_status=excluded.last_training_status""",
            (now, count, status),
        ),
        component="ml_pipeline",
    )


def process_ml_pipeline(connection, *, now=None):
    """Backfill eligible decisions, mature safe labels, and retrain if ready."""
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("ML pipeline time must be timezone-aware.")
    backfilled = _backfill_decisions(connection)
    matured = _refresh_outcomes(connection, now.astimezone(timezone.utc))
    trained = _train_if_ready(connection, _now())
    if backfilled or matured or trained:
        LOGGER.info(
            "ML shadow cycle backfilled=%s outcomes_updated=%s training=%s",
            backfilled, matured, trained or "not_ready",
        )
    return {"backfilled": backfilled, "outcomes_updated": matured, "training": trained}
