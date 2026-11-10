import json
import sqlite3
import unittest
from datetime import datetime, timedelta, timezone

from app import callouts, db


class VerifiedMigrationCalloutTests(unittest.TestCase):
    def setUp(self):
        self.connection = sqlite3.connect(":memory:")
        self.connection.row_factory = sqlite3.Row
        migration_time = 1_800_000_000
        self.snapshot = {
            "id": 2,
            "mint": "TrackedMint",
            "ts": datetime.fromtimestamp(
                migration_time + 15, timezone.utc
            ).isoformat(),
            "lifecycle_observed_at": datetime.fromtimestamp(
                migration_time + 10, timezone.utc
            ).isoformat(),
            "lifecycle_source": "pumpportal",
            "lifecycle_launchpad": "pump.fun",
            "lifecycle_status": "MIGRATED_CONFIRMED",
            "lifecycle_mint": "TrackedMint",
            "lifecycle_migration_signature": "verified-signature",
            "lifecycle_destination_pool": "verified-pool",
            "lifecycle_evidence_json": json.dumps({
                "pumpportal_migration_event": True,
                "received_at": datetime.fromtimestamp(
                    migration_time + 10, timezone.utc
                ).isoformat(),
                "event": {
                    "txType": "migrate",
                    "mint": "TrackedMint",
                    "signature": "verified-signature",
                    "pool": "verified-pool",
                },
            }),
        }

    def tearDown(self):
        self.connection.close()

    def test_verified_migration_does_not_require_prior_active_observation(self):
        self.assertEqual(callouts._stage(self.snapshot), "post-migration")

    def test_exact_pumpswap_pair_without_pumpportal_event_is_not_eligible(self):
        observed_at = self.snapshot["lifecycle_observed_at"]
        candidate = {
            **self.snapshot,
            "lifecycle_source": "dexscreener_pumpswap",
            "lifecycle_migration_signature": None,
            "lifecycle_destination_pool": "verified-pool",
            "pair_address": "verified-pool",
            "pairing_status": "verified_exact_mint",
            "target_token_mint": "TrackedMint",
            "market_source_ts": observed_at,
            "lifecycle_evidence_json": json.dumps({
                "pumpportal_migration_event": False,
                "migration_market_recovery": True,
                "provider": "dexscreener",
                "dex_id": "pumpswap",
                "pair_address": "verified-pool",
                "market_source_ts": observed_at,
                "pairing_context": {
                    "pairing_status": "verified_exact_mint",
                    "target_token_mint": "TrackedMint",
                    "pair_address": "verified-pool",
                    "dex_id": "pumpswap",
                },
            }),
        }
        self.assertIsNone(callouts._stage(candidate))
        self.assertIsNone(callouts._stage({
            **candidate,
            "pair_address": "different-pool",
        }))

    def test_incomplete_or_missing_migration_evidence_is_ineligible(self):
        base = json.loads(self.snapshot["lifecycle_evidence_json"])
        cases = (
            {**base, "pumpportal_migration_event": False},
            {**base, "event": {**base["event"], "mint": "OtherMint"}},
            {**base, "event": {**base["event"], "signature": "other-signature"}},
            {**base, "event": {**base["event"], "pool": "other-pool"}},
            {**base, "event": {**base["event"], "txType": "create"}},
            {**base, "received_at": "invalid"},
        )
        for evidence in cases:
            with self.subTest(evidence=evidence):
                candidate = {
                    **self.snapshot,
                    "lifecycle_evidence_json": json.dumps(evidence),
                }
                self.assertIsNone(callouts._stage(candidate))

    def test_future_stale_and_invalid_migration_times_are_ineligible(self):
        base = json.loads(self.snapshot["lifecycle_evidence_json"])
        invalid_time = {**base, "received_at": "not-a-timestamp"}
        self.assertIsNone(callouts._stage({
            **self.snapshot,
            "lifecycle_evidence_json": json.dumps(invalid_time),
        }))

        snapshot_time = datetime.fromisoformat(self.snapshot["ts"])
        future_time = snapshot_time + timedelta(seconds=1)
        future_received = {
            **self.snapshot,
            "lifecycle_observed_at": future_time.isoformat(),
            "lifecycle_evidence_json": json.dumps({
                **base,
                "received_at": future_time.isoformat(),
            }),
        }
        self.assertIsNone(callouts._stage(future_received))

        stale = (snapshot_time - timedelta(seconds=181)).isoformat()
        self.assertEqual(callouts._stage({
            **self.snapshot,
            "lifecycle_observed_at": stale,
            "lifecycle_evidence_json": json.dumps({
                **base,
                "received_at": stale,
            }),
        }), "post-migration")

        after_snapshot = (snapshot_time + timedelta(seconds=5)).isoformat()
        self.assertIsNone(callouts._stage({
            **self.snapshot,
            "lifecycle_observed_at": after_snapshot,
            "lifecycle_evidence_json": json.dumps({
                **base,
                "received_at": after_snapshot,
            }),
        }))

    def test_wrong_launchpad_source_status_or_mint_is_ineligible(self):
        for changes in (
            {"lifecycle_source": "helius_rpc"},
            {"lifecycle_launchpad": "other"},
            {"lifecycle_status": "CURVE_COMPLETE_NOT_MIGRATED"},
            {"lifecycle_mint": "DifferentMint"},
        ):
            with self.subTest(changes=changes):
                self.assertIsNone(callouts._stage({
                    **self.snapshot,
                    **changes,
                }))

    def test_pre_migration_stage_requires_matching_create_event(self):
        created_at = datetime.fromtimestamp(1_800_000_000, timezone.utc)
        evidence = {
            "pumpportal_token_creation_event": True,
            "event_id": "pre:create-signature",
            "received_at": created_at.isoformat(),
            "event": {
                "txType": "create",
                "mint": "TrackedMint",
                "signature": "create-signature",
            },
        }
        snapshot = {
            **self.snapshot,
            "ts": (created_at + timedelta(seconds=1)).isoformat(),
            "lifecycle_observed_at": created_at.isoformat(),
            "lifecycle_source": "pumpportal",
            "lifecycle_launchpad": "pump.fun",
            "lifecycle_status": "PRE_MIGRATION_CONFIRMED",
            "lifecycle_mint": "TrackedMint",
            "lifecycle_evidence_json": json.dumps(evidence),
        }

        self.assertEqual(callouts._stage(snapshot), "pre-migration")
        self.assertIsNone(callouts._stage({
            **snapshot,
            "lifecycle_evidence_json": json.dumps({
                **evidence,
                "event": {
                    **evidence["event"],
                    "signature": "different-signature",
                },
            }),
        }))

    def test_pre_migration_frozen_rule_uses_the_requested_9k_liquidity_floor(self):
        pre_rule = callouts._read_rule("pre-migration")
        post_rule = callouts._read_rule("post-migration")
        pre_liquidity = next(
            item["value"] for item in pre_rule["conditions"]
            if item.get("field") == "liquidity_usd"
        )
        post_liquidity = next(
            item["value"] for item in post_rule["conditions"]
            if item.get("field") == "liquidity_usd"
        )

        self.assertEqual(pre_liquidity, 9_000)
        self.assertEqual(post_liquidity, 10_000)

    def test_pre_migration_age_gate_uses_verified_creation_time(self):
        db.initialize_mint_creation_schema(self.connection)
        decision_time = datetime.fromtimestamp(1_800_000_000, timezone.utc)
        created_at = decision_time - timedelta(minutes=59, seconds=59)
        self.connection.execute(
            """INSERT INTO mint_creation_observations
            (mint,signature,observed_at,block_time,verification_status,
             evidence_json)
            VALUES ('TrackedMint','create-signature',?,?,'verified','{}')""",
            (decision_time.isoformat(), created_at.isoformat()),
        )
        snapshot = {"mint": "TrackedMint", "ts": decision_time.isoformat()}

        self.assertEqual(
            callouts._premigration_token_age_gate(
                self.connection, snapshot
            )["status"],
            "PASS",
        )
        self.connection.execute(
            "UPDATE mint_creation_observations SET block_time=?",
            ((decision_time - timedelta(minutes=60)).isoformat(),),
        )
        self.assertEqual(
            callouts._premigration_token_age_gate(
                self.connection, snapshot
            )["status"],
            "FAIL",
        )

    def test_pre_migration_search_fee_gate_requires_at_least_2_5_sol(self):
        db.initialize_pumpportal_schema(self.connection)
        decision_time = datetime.fromtimestamp(1_800_000_000, timezone.utc)
        event = {
            "txType": "create",
            "mint": "TrackedMint",
            "signature": "create-signature",
        }
        self.connection.execute(
            """INSERT INTO pumpportal_token_creation_event_inbox
            (event_id,mint,received_at,event_json,processing_status)
            VALUES ('create-signature','TrackedMint',?,?,'candidate_saved')""",
            (decision_time.isoformat(), json.dumps(event)),
        )
        self.connection.execute(
            """INSERT INTO migration_enrichment_jobs
            (event_id,mint,event_received_at,search_status,search_fee_total,
             search_data_received_at,created_at,updated_at)
            VALUES ('pre:create-signature','TrackedMint',?,'complete',2.5,?,?,?)""",
            (
                decision_time.isoformat(),
                decision_time.isoformat(),
                decision_time.isoformat(),
                decision_time.isoformat(),
            ),
        )
        snapshot = {
            "mint": "TrackedMint",
            "ts": decision_time.isoformat(),
            "lifecycle_evidence_json": json.dumps({
                "event_id": "pre:create-signature",
            }),
        }

        self.assertEqual(
            callouts._premigration_search_fee_gate(
                self.connection, snapshot
            )["status"],
            "PASS",
        )
        self.connection.execute(
            """UPDATE migration_enrichment_jobs SET search_fee_total=2.499
            WHERE event_id='pre:create-signature'"""
        )
        self.assertEqual(
            callouts._premigration_search_fee_gate(
                self.connection, snapshot
            )["status"],
            "FAIL",
        )

    def test_unverified_rugcheck_cluster_shape_defers_callout(self):
        self.connection.execute(
            """CREATE TABLE security_observations (
                id INTEGER PRIMARY KEY,
                mint TEXT NOT NULL,
                observed_at TEXT NOT NULL,
                report_parse_status TEXT,
                report_semantic_status TEXT,
                report_json TEXT
            )"""
        )
        observed_at = datetime.fromtimestamp(1_800_000_000, timezone.utc)
        self.connection.execute(
            """INSERT INTO security_observations
            (mint,observed_at,report_parse_status,report_semantic_status,
             report_json)
            VALUES ('TrackedMint',?,'valid','valid',?)""",
            (
                observed_at.isoformat(),
                json.dumps({"insiderNetworks": [{"share": 0.2}]}),
            ),
        )

        result = callouts._premigration_single_cluster_gate(
            self.connection,
            {"mint": "TrackedMint", "ts": observed_at.isoformat()},
        )

        self.assertEqual(result["status"], "UNSUPPORTED")
        self.assertEqual(
            result["reason"], "rugcheck_cluster_share_schema_not_verified"
        )

    def test_duplicate_callouts_remain_prevented_by_uniqueness(self):
        db.initialize_callout_schema(self.connection)
        values = (
            "TrackedMint", "post-migration", 2, self.snapshot["ts"], None, None,
            None, "verified-pool", None, "{}", "{}", "unavailable", "queued",
            2, None, None, None, None, self.snapshot["ts"], self.snapshot["ts"],
        )
        statement = """INSERT OR IGNORE INTO automatic_callouts
            (mint,stage,snapshot_id,callout_ts,entry_mcap,entry_price,
             entry_liquidity_usd,pair_address,dex_id,decision_features_json,
             assessment_json,narrative_status,delivery_status,
             performance_cursor_snapshot_id,peak_mcap,peak_mcap_ts,peak_price,
             peak_price_ts,created_at,updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)"""
        self.connection.execute(statement, values)
        duplicate = list(values)
        duplicate[2] = 3
        self.assertEqual(
            self.connection.execute(statement, duplicate).rowcount,
            0,
        )
        self.assertEqual(
            self.connection.execute(
                "SELECT COUNT(*) FROM automatic_callouts"
            ).fetchone()[0],
            1,
        )


if __name__ == "__main__":
    unittest.main()
