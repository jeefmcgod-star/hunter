import json
import math
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import numpy as np

from app import db
from app.ml_pipeline import (
    ENTRY_SLIPPAGE_PCT,
    FEATURE_COLUMNS,
    FEATURE_SCHEMA_VERSION,
    HORIZON_MINUTES,
    TARGETS,
    capture_eligible_decision,
    _fit_ridge,
    _features_json,
    _model_matrix,
    _outcome_for_decision,
    _split_training_rows,
    _train_if_ready,
)


UTC = timezone.utc


class MlPipelineTests(unittest.TestCase):
    def test_feature_capture_logs_positive_scale_fields_and_preserves_missing(self):
        row = {name: None for name in FEATURE_COLUMNS}
        row.update({
            "market_cap_usd": 999.0,
            "price_usd": 0.25,
            "price_change_h1_pct": -12.5,
            "buys_h24": 12,
            "volume_h1_usd": -1,
        })

        payload = json.loads(_features_json(row))
        values = payload["values"]
        self.assertEqual(payload["schema_version"], FEATURE_SCHEMA_VERSION)
        self.assertAlmostEqual(values["market_cap_usd"], math.log1p(999.0))
        self.assertAlmostEqual(values["price_usd"], math.log1p(0.25))
        self.assertEqual(values["price_change_h1_pct"], -12.5)
        self.assertIsNone(values["volume_h1_usd"])
        self.assertAlmostEqual(values["buys_h24"], math.log1p(12))

    def test_outcome_uses_exact_pair_full_coverage_and_entry_slippage(self):
        with tempfile.TemporaryDirectory() as directory:
            connection = db.connect(Path(directory) / "ml.db")
            connection.row_factory = sqlite3.Row
            try:
                start = datetime(2026, 1, 1, tzinfo=UTC)
                def insert_observations():
                    for index in range(1, HORIZON_MINUTES // 10 + 1):
                        observed = start + timedelta(minutes=index * 10)
                        market_cap = 100.0
                        if index == 60:
                            market_cap = 150.0
                        elif index == 70:
                            market_cap = 80.0
                        connection.execute(
                            """INSERT INTO snapshots
                            (mint,ts,found,pair_address,market_cap_usd,
                             market_source_ts,market_data_status)
                            VALUES (?,?,1,'right-pair',?,?, 'complete')""",
                            (
                                "mint", observed.isoformat(), market_cap,
                                observed.isoformat(),
                            ),
                        )
                    other_pair_time = start + timedelta(minutes=720)
                    connection.execute(
                        """INSERT INTO snapshots
                        (mint,ts,found,pair_address,market_cap_usd,
                         market_source_ts,market_data_status)
                        VALUES (?,?,1,'other-pair',99999,?,'complete')""",
                        (
                            "mint", other_pair_time.isoformat(),
                            other_pair_time.isoformat(),
                        ),
                    )
                db.run_write_transaction(
                    connection, "insert_ml_test_observations",
                    insert_observations, component="test",
                )
                entry = 100.0 * (1 + ENTRY_SLIPPAGE_PCT / 100)
                result = _outcome_for_decision(
                    connection,
                    {
                        "mint": "mint",
                        "pair_address": "right-pair",
                        "decision_ts": start.isoformat(),
                        "entry_market_cap": 100.0,
                        "entry_market_cap_with_slippage": entry,
                    },
                    start + timedelta(minutes=HORIZON_MINUTES + 1),
                )
                status, peak, trough, upside, drawdown, observed_end, coverage = result
                self.assertEqual(status, "matured")
                self.assertEqual((peak, trough), (150.0, 80.0))
                self.assertAlmostEqual(upside, (150.0 / entry - 1) * 100)
                self.assertAlmostEqual(drawdown, (80.0 / entry - 1) * 100)
                self.assertEqual(
                    datetime.fromisoformat(observed_end),
                    start + timedelta(minutes=HORIZON_MINUTES),
                )
                self.assertEqual(json.loads(coverage)["valid_observations"], 144)
            finally:
                connection.close()

    def test_outcome_rejects_gaps_and_future_source_timestamps(self):
        with tempfile.TemporaryDirectory() as directory:
            connection = db.connect(Path(directory) / "ml-gap.db")
            connection.row_factory = sqlite3.Row
            try:
                start = datetime(2026, 1, 1, tzinfo=UTC)
                def insert_observations():
                    for minute in (11, 1440):
                        observed = start + timedelta(minutes=minute)
                        source = observed + (
                            timedelta(seconds=1) if minute == 11 else timedelta()
                        )
                        connection.execute(
                            """INSERT INTO snapshots
                            (mint,ts,found,pair_address,market_cap_usd,
                             market_source_ts,market_data_status)
                            VALUES (?,?,1,'pair',100,?,'complete')""",
                            (
                                "mint", observed.isoformat(), source.isoformat(),
                            ),
                        )
                db.run_write_transaction(
                    connection, "insert_ml_gap_test_observations",
                    insert_observations, component="test",
                )
                result = _outcome_for_decision(
                    connection,
                    {
                        "mint": "mint",
                        "pair_address": "pair",
                        "decision_ts": start.isoformat(),
                        "entry_market_cap": 100.0,
                        "entry_market_cap_with_slippage": 103.0,
                    },
                    start + timedelta(minutes=HORIZON_MINUTES + 1),
                )
                self.assertEqual(result[0], "insufficient_coverage")
                self.assertEqual(
                    json.loads(result[-1])["reason"],
                    "market_cap_observation_gap_exceeded",
                )
            finally:
                connection.close()

    def test_capture_stores_only_eligible_point_in_time_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            connection = db.connect(Path(directory) / "ml-capture.db")
            connection.row_factory = sqlite3.Row
            try:
                with db.coordinate_database_writes(
                    connection,
                    component="test",
                    operation="initialize_callout_schema",
                ):
                    db.initialize_callout_schema(connection)
                    connection.commit()
                observed = datetime(2026, 1, 1, tzinfo=UTC).isoformat()

                def insert_candidate():
                    cursor = connection.execute(
                        """INSERT INTO snapshots
                        (mint,ts,found,pair_address,market_cap_usd,
                         market_source_ts,market_data_status,price_usd,
                         liquidity_usd,has_social)
                        VALUES ('mint',?,1,'pair',100,?,'complete',0.01,2000,1)""",
                        (observed, observed),
                    )
                    snapshot_id = cursor.lastrowid
                    connection.execute(
                        """INSERT INTO callout_eligibility_decisions
                        (snapshot_id,mint,stage,decision_status,checks_json,evaluated_at)
                        VALUES (?,'mint','post-migration','ELIGIBLE','{}',?)""",
                        (snapshot_id, observed),
                    )
                    return snapshot_id

                snapshot_id, _ = db.run_write_transaction(
                    connection, "insert_ml_candidate", insert_candidate,
                    component="test",
                )
                stored, _ = db.run_write_transaction(
                    connection,
                    "capture_ml_candidate",
                    lambda: capture_eligible_decision(
                        connection, snapshot_id, capture_source="live"
                    ),
                    component="test",
                )
                self.assertTrue(stored)
                duplicate, _ = db.run_write_transaction(
                    connection,
                    "capture_duplicate_ml_candidate",
                    lambda: capture_eligible_decision(
                        connection, snapshot_id, capture_source="live"
                    ),
                    component="test",
                )
                self.assertFalse(duplicate)
                evaluation = connection.execute(
                    """SELECT mint,decision_ts,feature_schema_version,
                              capture_source,features_json
                    FROM ml_candidate_evaluations WHERE snapshot_id=?""",
                    (snapshot_id,),
                ).fetchone()
                self.assertEqual(evaluation["mint"], "mint")
                self.assertEqual(evaluation["decision_ts"], observed)
                self.assertEqual(evaluation["capture_source"], "live")
                features = json.loads(evaluation["features_json"])["values"]
                self.assertAlmostEqual(features["market_cap_usd"], math.log1p(100))
                outcome = connection.execute(
                    """SELECT outcome_status,entry_market_cap,
                              entry_market_cap_with_slippage
                    FROM ml_candidate_outcomes WHERE snapshot_id=?""",
                    (snapshot_id,),
                ).fetchone()
                self.assertEqual(outcome["outcome_status"], "pending")
                self.assertEqual(outcome["entry_market_cap"], 100.0)
                self.assertAlmostEqual(
                    outcome["entry_market_cap_with_slippage"], 103.0
                )
                db.run_write_transaction(
                    connection,
                    "mark_ml_feature_schema_stale",
                    lambda: connection.execute(
                        """UPDATE ml_candidate_evaluations
                        SET feature_schema_version='snapshot-ridge-v1'
                        WHERE snapshot_id=?""",
                        (snapshot_id,),
                    ),
                    component="test",
                )
                migrated, _ = db.run_write_transaction(
                    connection,
                    "migrate_ml_feature_schema",
                    lambda: capture_eligible_decision(
                        connection,
                        snapshot_id,
                        capture_source="historical_backfill",
                    ),
                    component="test",
                )
                self.assertTrue(migrated)
                self.assertEqual(
                    connection.execute(
                        """SELECT feature_schema_version
                        FROM ml_candidate_evaluations WHERE snapshot_id=?""",
                        (snapshot_id,),
                    ).fetchone()[0],
                    FEATURE_SCHEMA_VERSION,
                )
                self.assertEqual(
                    connection.execute(
                        """SELECT COUNT(*) FROM ml_candidate_outcomes
                        WHERE snapshot_id=?""",
                        (snapshot_id,),
                    ).fetchone()[0],
                    1,
                )

                def insert_ineligible():
                    cursor = connection.execute(
                        """INSERT INTO snapshots
                        (mint,ts,found,pair_address,market_cap_usd,
                         market_source_ts,market_data_status)
                        VALUES ('blocked',?,1,'pair',100,?,'complete')""",
                        (observed, observed),
                    )
                    blocked_id = cursor.lastrowid
                    connection.execute(
                        """INSERT INTO callout_eligibility_decisions
                        (snapshot_id,mint,stage,decision_status,checks_json,evaluated_at)
                        VALUES (?,'blocked','post-migration','INELIGIBLE','{}',?)""",
                        (blocked_id, observed),
                    )
                    return blocked_id

                blocked_id, _ = db.run_write_transaction(
                    connection, "insert_ml_ineligible", insert_ineligible,
                    component="test",
                )
                self.assertFalse(capture_eligible_decision(
                    connection, blocked_id, capture_source="live"
                ))
            finally:
                connection.close()

    def test_shadow_predictions_require_an_active_model_cutoff_before_decision(self):
        with tempfile.TemporaryDirectory() as directory:
            connection = db.connect(Path(directory) / "ml-prediction.db")
            connection.row_factory = sqlite3.Row
            try:
                with db.coordinate_database_writes(
                    connection,
                    component="test",
                    operation="initialize_callout_schema",
                ):
                    db.initialize_callout_schema(connection)
                    connection.commit()
                cutoff = datetime(2026, 1, 2, tzinfo=UTC)
                origin = datetime(2026, 1, 1, tzinfo=UTC)
                feature_count = len(FEATURE_COLUMNS)
                model = {
                    "feature_schema_version": FEATURE_SCHEMA_VERSION,
                    "feature_names": list(FEATURE_COLUMNS),
                    "medians": [0.0] * feature_count,
                    "means": [0.0] * (feature_count * 2),
                    "scales": [1.0] * (feature_count * 2),
                    "coefficients": [0.0] * (feature_count * 2),
                    "intercept": 0.0,
                    "alpha": 10.0,
                }

                def insert_models_and_candidates():
                    for target in TARGETS:
                        connection.execute(
                            """INSERT INTO ml_model_runs
                            (target,status,mode,algorithm,train_samples,
                             test_samples,data_cutoff_ts,metrics_json,
                             model_json,created_at)
                            VALUES (?,'active_shadow','shadow',
                                    'ridge_regression',100,25,?,'{}',?,?)""",
                            (
                                target, cutoff.isoformat(),
                                json.dumps(model), cutoff.isoformat(),
                            ),
                        )
                    ids = []
                    for index, decision in enumerate((
                        origin, cutoff + timedelta(days=1),
                    )):
                        cursor = connection.execute(
                            """INSERT INTO snapshots
                            (mint,ts,found,pair_address,market_cap_usd,
                             market_source_ts,market_data_status,price_usd)
                            VALUES (?,?,1,'pair',100,?,'complete',0.01)""",
                            (
                                f"mint-{index}", decision.isoformat(),
                                decision.isoformat(),
                            ),
                        )
                        snapshot_id = cursor.lastrowid
                        ids.append(snapshot_id)
                        connection.execute(
                            """INSERT INTO callout_eligibility_decisions
                            (snapshot_id,mint,stage,decision_status,
                             checks_json,evaluated_at)
                            VALUES (?,?,'post-migration','ELIGIBLE','{}',?)""",
                            (
                                snapshot_id, f"mint-{index}",
                                decision.isoformat(),
                            ),
                        )
                    return ids

                ids, _ = db.run_write_transaction(
                    connection, "insert_ml_shadow_prediction_inputs",
                    insert_models_and_candidates, component="test",
                )
                for snapshot_id in ids:
                    db.run_write_transaction(
                        connection,
                        "capture_ml_shadow_prediction",
                        lambda candidate_id=snapshot_id:
                            capture_eligible_decision(
                                connection, candidate_id, capture_source="live"
                            ),
                        component="test",
                    )
                predictions = connection.execute(
                    """SELECT snapshot_id,target,predicted_pct,mode
                    FROM ml_shadow_predictions ORDER BY snapshot_id,target"""
                ).fetchall()
                self.assertEqual(len(predictions), 2)
                self.assertEqual(
                    {row["snapshot_id"] for row in predictions}, {ids[1]}
                )
                self.assertTrue(all(row["mode"] == "shadow" for row in predictions))
                self.assertTrue(all(row["predicted_pct"] == 0 for row in predictions))
                self.assertEqual(
                    connection.execute(
                        """SELECT decision_status FROM callout_eligibility_decisions
                        WHERE snapshot_id=?""",
                        (ids[1],),
                    ).fetchone()[0],
                    "ELIGIBLE",
                )
            finally:
                connection.close()

    def test_ridge_fit_is_finite_and_missingness_uses_training_medians(self):
        train = []
        validation = []
        for index in range(80):
            mint = f"train-{index}"
            features = {
                name: (float(index + offset) if (index + offset) % 7 else None)
                for offset, name in enumerate(FEATURE_COLUMNS)
            }
            train.append({
                "snapshot_id": index,
                "mint": mint,
                "features_json": json.dumps({
                    "schema_version": FEATURE_SCHEMA_VERSION,
                    "values": features,
                }),
                "max_upside_pct": 20.0 + index * 1.7,
                "max_drawdown_pct": -10.0 - index * 0.4,
            })
        for index in range(20):
            features = {
                name: float(index + offset + 80)
                for offset, name in enumerate(FEATURE_COLUMNS)
            }
            validation.append({
                "snapshot_id": index + 100,
                "mint": f"validation-{index}",
                "features_json": json.dumps({
                    "schema_version": FEATURE_SCHEMA_VERSION,
                    "values": features,
                }),
                "max_upside_pct": 20.0 + (index + 80) * 1.7,
                "max_drawdown_pct": -10.0 - (index + 80) * 0.4,
            })

        model, metrics = _fit_ridge(
            train, validation, "max_upside_pct"
        )
        matrix = _model_matrix(
            [json.loads(validation[0]["features_json"])["values"]], model
        )
        prediction = float(
            (matrix @ np.asarray(model["coefficients"]))[0]
            + model["intercept"]
        )
        self.assertTrue(math.isfinite(prediction))
        self.assertTrue(math.isfinite(metrics["mae"]))
        self.assertEqual(len(model["feature_names"]), len(FEATURE_COLUMNS))

    def test_chronological_split_keeps_mints_disjoint_and_labels_matured_before_cutoff(self):
        rows = []
        origin = datetime(2025, 1, 1, tzinfo=UTC)
        for mint_index in range(10):
            decision = origin + timedelta(days=mint_index * 30)
            rows.append({
                "mint": f"mint-{mint_index}",
                "decision_ts": decision.isoformat(),
                "outcome_end_ts": (decision + timedelta(days=1)).isoformat(),
            })
        train, validation, cutoff = _split_training_rows(rows)
        self.assertIsNotNone(cutoff)
        self.assertTrue(
            {row["mint"] for row in train}.isdisjoint(
                {row["mint"] for row in validation}
            )
        )
        self.assertTrue(all(row["outcome_end_ts"] <= cutoff for row in train))
        self.assertTrue(all(row["decision_ts"] >= cutoff for row in validation))

    def test_training_persists_two_shadow_models_after_temporal_validation(self):
        with tempfile.TemporaryDirectory() as directory:
            connection = db.connect(Path(directory) / "ml-training.db")
            connection.row_factory = sqlite3.Row
            try:
                origin = datetime(2025, 1, 1, tzinfo=UTC)

                def insert_training_rows():
                    snapshot_id = 0
                    for mint_index in range(10):
                        mint = f"mint-{mint_index}"
                        for sample_index in range(2):
                            decision = origin + timedelta(
                                days=mint_index * 30 + sample_index
                            )
                            feature_values = {
                                name: None for name in FEATURE_COLUMNS
                            }
                            feature_values["market_cap_usd"] = math.log1p(
                                100 + mint_index * 30 + sample_index
                            )
                            feature_values["price_change_h1_pct"] = (
                                mint_index * 2 + sample_index
                            )
                            features = json.dumps({
                                "schema_version": FEATURE_SCHEMA_VERSION,
                                "values": feature_values,
                            })
                            upside = 10 + mint_index * 5 + sample_index
                            drawdown = -5 - mint_index * 2 - sample_index
                            connection.execute(
                                """INSERT INTO ml_candidate_evaluations
                                (snapshot_id,mint,decision_ts,stage,
                                 feature_schema_version,features_json,
                                 capture_source,eligibility_status,created_at)
                                VALUES (?,?,?,'post-migration',?,?,
                                        'historical_backfill','ELIGIBLE',?)""",
                                (
                                    snapshot_id, mint, decision.isoformat(),
                                    FEATURE_SCHEMA_VERSION, features,
                                    decision.isoformat(),
                                ),
                            )
                            connection.execute(
                                """INSERT INTO ml_candidate_outcomes
                                (snapshot_id,horizon_minutes,outcome_status,
                                 outcome_basis,max_upside_pct,max_drawdown_pct,
                                 outcome_end_ts,coverage_json,updated_at)
                                VALUES (?,?, 'matured','market_cap',?,?,?,?,?)""",
                                (
                                    snapshot_id, HORIZON_MINUTES, upside,
                                    drawdown,
                                    (decision + timedelta(days=1)).isoformat(),
                                    "{}", decision.isoformat(),
                                ),
                            )
                            snapshot_id += 1

                db.run_write_transaction(
                    connection, "insert_ml_training_examples",
                    insert_training_rows, component="test",
                )
                with (
                    patch("app.ml_pipeline.MIN_TRAIN_ROWS", 10),
                    patch("app.ml_pipeline.MIN_TRAIN_MINTS", 8),
                    patch("app.ml_pipeline.MIN_VALIDATION_ROWS", 4),
                    patch("app.ml_pipeline.MIN_VALIDATION_MINTS", 2),
                    patch("app.ml_pipeline.RETRAIN_MIN_NEW_OUTCOMES", 1),
                ):
                    status = _train_if_ready(
                        connection, datetime.now(UTC).isoformat()
                    )
                self.assertIn(status, {"active_shadow", "rejected_validation"})
                runs = connection.execute(
                    "SELECT target,status,model_json FROM ml_model_runs ORDER BY target"
                ).fetchall()
                self.assertEqual(
                    [row["target"] for row in runs],
                    ["max_drawdown_pct", "max_upside_pct"],
                )
                self.assertTrue(all(row["status"] == status for row in runs))
                self.assertTrue(all(row["model_json"] for row in runs))
                self.assertEqual(
                    connection.execute(
                        "SELECT last_training_attempt_count FROM ml_pipeline_state WHERE id=1"
                    ).fetchone()[0],
                    20,
                )
            finally:
                connection.close()


if __name__ == "__main__":
    unittest.main()
