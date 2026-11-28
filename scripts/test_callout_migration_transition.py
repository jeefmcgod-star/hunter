import json
import sqlite3
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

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
