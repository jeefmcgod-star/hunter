import json
import sqlite3
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from app import rugcheck_logger
from app.db import run_write_transaction
from app.mint_authority import _base58_encode


def _key(seed):
    return _base58_encode(bytes((seed + offset) % 256 for offset in range(32)))


class _Response:
    status_code = 200
    is_success = True

    def __init__(self, payload):
        self.payload = payload

    def json(self):
        return self.payload


class _Client:
    def __init__(self, payload):
        self.payload = payload

    def get(self, *_args, **_kwargs):
        return _Response(self.payload)


class _InvalidJsonResponse(_Response):
    def json(self):
        raise ValueError("invalid JSON")


class _InvalidJsonClient:
    def get(self, *_args, **_kwargs):
        return _InvalidJsonResponse(None)


class RugCheckLockEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tempdir.name) / "rugcheck.db"
        self.connection = sqlite3.connect(self.db_path)
        self.connection.row_factory = sqlite3.Row
        with patch("app.rugcheck_logger.DB_PATH", self.db_path):
            rugcheck_logger.initialize_schema()
        self.mint = _key(1)
        self.pool = _key(2)
        self.quote_mint = _key(3)
        self.lp_mint = _key(4)
        self.now = datetime.now(timezone.utc).isoformat()

    def tearDown(self):
        self.connection.close()
        self.tempdir.cleanup()

    def test_frozen_rule_requires_0_04x_h24_volume_to_market_cap(self):
        rule = rugcheck_logger.load_rule()
        fields = {condition["field"] for condition in rule["conditions"]}
        self.assertIn("volume_to_market_cap_h24", fields)
        volume = next(
            condition for condition in rule["conditions"]
            if condition["field"] == "volume_to_market_cap_h24"
        )
        self.assertEqual((volume["op"], volume["value"]), (">=", 0.04))

    def _report(self):
        return {
            "mint": self.mint,
            "updatedAt": self.now,
            "markets": [
                {
                    "pubkey": self.pool,
                    "mintA": self.mint,
                    "mintB": self.quote_mint,
                    "mintLP": self.lp_mint,
                    "lp": {
                        "lpLocked": 1250,
                        "lpLockedPct": 12.5,
                        "lpLockedUSD": 77.4,
                        "lpTotalSupply": 10000,
                        "unknownNested": {"retained": True, "none": None},
                    },
                    "unknownMarketField": [None, False, {"x": 1}],
                },
                {
                    "pubkey": _key(5),
                    "mintA": _key(6),
                    "mintB": self.quote_mint,
                    "lp": {"lpLockedPct": 99},
                },
                None,
            ],
            "lockers": {
                self.pool: {
                    "programID": "LockerProgram",
                    "owner": "LockerAuthority",
                    "unlockDate": 1770000000,
                    "usdcLocked": 77.4,
                    "type": "provider locker type",
                    "unknown": None,
                }
            },
            "nullField": None,
            "falseField": False,
            "unknownEnvelope": {"nested": ["kept", None, True]},
        }

    def _candidate(self, snapshot_id):
        return {
            "mint": self.mint,
            "snapshot_id": snapshot_id,
            "ts": self.now,
            "liquidity_usd": 10.0,
            "mcap": 100.0,
            "known_pool_addresses": [self.pool],
        }

    def _insert_observation(self, snapshot_id, row):
        with patch("app.rugcheck_logger.DB_PATH", self.db_path):
            connection = rugcheck_logger.open_database()
        try:
            run_write_transaction(
                connection,
                "insert_test_security_observation",
                lambda: connection.execute(
                    rugcheck_logger.INSERT_SECURITY_OBSERVATION, row
                ),
                component="test",
            )
        finally:
            connection.close()

    def test_market_lock_values_are_exact_mint_and_pool_attributed(self):
        report = self._report()
        evidence = rugcheck_logger.lp_lock_evidence(
            report, self.mint, report["updatedAt"], self.now,
            known_pool_addresses=[self.pool],
        )
        self.assertEqual(evidence["status"], "partial")
        self.assertEqual(evidence["malformed_market_count"], 1)
        self.assertEqual(len(evidence["markets"]), 1)
        pool = evidence["markets"][0]
        self.assertEqual(pool["pool_address"], self.pool)
        self.assertEqual(pool["token_mint"], self.mint)
        self.assertEqual(pool["other_mint"], self.quote_mint)
        self.assertEqual(pool["pool_attribution_status"], "matches_hunter_observed_pool")
        self.assertEqual(pool["lp_asset_identity_status"],
                         "provider_reported_address_format_valid_not_on_chain_verified")
        self.assertEqual(pool["lock_status"], "provider_reported_nonzero_value")
        self.assertEqual(pool["verification_status"],
                         "provider_claim_not_on_chain_verified")
        self.assertEqual(pool["lp_locked"], {
            "value": 1250,
            "unit": "provider_reported_value_unit_unverified",
            "unit_status": "unsupported_by_published_full_report_schema",
        })
        self.assertEqual(pool["lp_locked_pct"], {
            "value": 12.5,
            "unit": "provider_reported_numeric_value",
            "unit_status": "scale_denominator_and_formula_unverified",
        })
        self.assertEqual(pool["lp_locked_usd"], {
            "value": 77.4,
            "unit": "USD_by_field_name_only",
            "unit_status": "provider_contract_semantics_unverified",
        })
        self.assertEqual(evidence["source_timestamp_status"], "timestamped_unbounded")
        self.assertEqual(evidence["currentness_status"], "unbounded_age")
        self.assertEqual(pool["lock_expiry_status"], "unsupported")
        self.assertEqual(pool["burn_status"], "unsupported")

    def test_zero_locked_share_is_not_called_burned_or_safe(self):
        report = self._report()
        report["markets"][0]["lp"]["lpLockedPct"] = 0
        report["markets"][0]["lp"]["lpLocked"] = 0
        evidence = rugcheck_logger.lp_lock_evidence(report, self.mint)
        pool = evidence["markets"][0]
        self.assertEqual(pool["lock_status"], "provider_reported_zero_value")
        self.assertEqual(pool["burn_status"], "unsupported")
        self.assertEqual(pool["lock_expiry_status"], "unsupported")

    def test_full_reported_percentage_is_preserved_as_provider_claim(self):
        report = self._report()
        report["markets"][0]["lp"]["lpLockedPct"] = 100
        evidence = rugcheck_logger.lp_lock_evidence(report, self.mint)
        pool = evidence["markets"][0]
        self.assertEqual(pool["lock_status"], "provider_reported_nonzero_value")
        self.assertEqual(pool["lock_percentage_status"], "available")
        self.assertEqual(pool["lp_locked_pct"]["value"], 100)

    def test_missing_null_malformed_and_invalid_values_remain_unavailable(self):
        cases = [
            (None, "invalid"),
            ({"mint": self.mint, "markets": None}, "unavailable"),
            ({"mint": self.mint, "markets": {}}, "invalid"),
            ({"mint": "OtherMint", "markets": []}, "invalid"),
            ({"mint": self.mint, "markets": [{"mintA": self.mint}]}, "invalid"),
        ]
        for report, expected_status in cases:
            with self.subTest(report=report):
                result = rugcheck_logger.lp_lock_evidence(report, self.mint)
                self.assertEqual(result["status"], expected_status)
                self.assertEqual(result["markets"], [])

        report = self._report()
        report["markets"][0]["lp"]["lpLockedPct"] = None
        report["markets"][0]["lp"]["lpLocked"] = "malformed"
        report["markets"][0]["lp"]["lpLockedUSD"] = -1
        pool = rugcheck_logger.lp_lock_evidence(report, self.mint)["markets"][0]
        self.assertEqual(pool["lock_status"], "invalid")
        self.assertEqual(pool["lock_amount_status"], "malformed")
        self.assertEqual(pool["lock_percentage_status"], "null")
        self.assertEqual(pool["lock_value_status"], "invalid")

        del report["markets"][0]["lp"]["lpLocked"]
        del report["markets"][0]["lp"]["lpLockedPct"]
        pool = rugcheck_logger.lp_lock_evidence(report, self.mint)["markets"][0]
        self.assertEqual(pool["lock_amount_status"], "missing")
        self.assertEqual(pool["lock_percentage_status"], "missing")

    def test_impossible_values_and_amount_percentage_disagreement_are_rejected(self):
        for field, value, expected in (
            ("lpLockedPct", True, "malformed"),
            ("lpLocked", float("inf"), "malformed"),
            ("lpLocked", -1, "invalid"),
            ("lpLockedUSD", float("inf"), "malformed"),
            ("lpLockedUSD", "not-a-number", "malformed"),
        ):
            with self.subTest(field=field, value=value):
                report = self._report()
                report["markets"][0]["lp"][field] = value
                pool = rugcheck_logger.lp_lock_evidence(
                    report, self.mint
                )["markets"][0]
                actual = (
                    pool["lock_percentage_status"] if field == "lpLockedPct"
                    else pool["lock_amount_status"] if field == "lpLocked"
                    else pool["lock_value_status"]
                )
                self.assertEqual(actual, expected)
                self.assertEqual(
                    pool["lock_status"],
                    "invalid" if field == "lpLockedPct"
                    else "provider_reported_nonzero_value",
                )

        for value in (100.01, 1_000_000):
            report = self._report()
            report["markets"][0]["lp"]["lpLockedPct"] = value
            pool = rugcheck_logger.lp_lock_evidence(report, self.mint)["markets"][0]
            self.assertEqual(pool["lock_percentage_status"], "available")
            self.assertEqual(pool["lp_locked_pct"]["value"], value)

        report = self._report()
        report["markets"][0]["lp"].update({"lpLocked": 0, "lpLockedPct": 4})
        pool = rugcheck_logger.lp_lock_evidence(report, self.mint)["markets"][0]
        self.assertEqual(pool["lock_status"], "provider_reported_nonzero_value")
        self.assertEqual(pool["lp_locked"]["value"], 0)
        self.assertEqual(pool["lp_locked_pct"]["value"], 4)

    def test_duplicate_pool_with_conflicting_lock_fields_is_explicitly_conflicting(self):
        report = self._report()
        duplicate = json.loads(json.dumps(report["markets"][0]))
        duplicate["lp"]["lpLockedPct"] = 0
        report["markets"].append(duplicate)
        evidence = rugcheck_logger.lp_lock_evidence(report, self.mint)
        self.assertEqual(evidence["status"], "conflicting")
        self.assertEqual(len(evidence["markets"]), 1)
        self.assertEqual(evidence["markets"][0]["lock_status"], "conflicting")

    def test_exact_pool_cross_check_distinguishes_unobserved_pool(self):
        report = self._report()
        evidence = rugcheck_logger.lp_lock_evidence(
            report, self.mint, report["updatedAt"], self.now,
            known_pool_addresses=[_key(7)],
        )
        pool = evidence["markets"][0]
        self.assertEqual(
            pool["pool_attribution_status"],
            "not_found_in_hunter_observed_pool_history",
        )
        self.assertEqual(pool["lock_status"], "provider_reported_nonzero_value")
        self.assertEqual(pool["verification_status"],
                         "provider_claim_not_on_chain_verified")

    def test_known_pool_lookup_ignores_legacy_migration_observations(self):
        self.connection.executescript("""
            CREATE TABLE pools (pool_address TEXT PRIMARY KEY, mint TEXT, first_seen_at TEXT);
            CREATE TABLE snapshots (
                id INTEGER PRIMARY KEY, mint TEXT, pair_address TEXT, found INTEGER
            );
            CREATE TABLE migration_observations (
                mint TEXT, from_pair_address TEXT, to_pair_address TEXT
            );
            CREATE TABLE token_lifecycle_observations (
                mint TEXT, destination_pool TEXT
            );
        """)
        self.connection.executemany(
            "INSERT INTO pools(pool_address,mint,first_seen_at) VALUES (?,?,?)",
            [(self.pool, self.mint, self.now), (_key(7), self.mint, self.now),
             (_key(8), self.quote_mint, self.now)],
        )
        self.connection.execute(
            "INSERT INTO snapshots(mint,pair_address,found) VALUES (?,?,1)",
            (self.mint, _key(9)),
        )
        self.connection.execute(
            "INSERT INTO migration_observations VALUES (?,?,?)",
            (self.mint, _key(10), _key(11)),
        )
        self.connection.execute(
            "INSERT INTO token_lifecycle_observations VALUES (?,?)",
            (self.mint, _key(12)),
        )
        self.assertEqual(
            rugcheck_logger.known_pool_addresses_for_mint(self.connection, self.mint),
            sorted([self.pool, _key(7), _key(9), _key(12)]),
        )

    def test_report_candidate_carries_known_pool_history_into_evidence_path(self):
        self.connection.executescript("""
            CREATE TABLE pools (pool_address TEXT PRIMARY KEY, mint TEXT, first_seen_at TEXT);
            CREATE TABLE snapshots (
                id INTEGER PRIMARY KEY, mint TEXT, ts TEXT, liquidity_usd REAL,
                market_cap_usd REAL, buys_h24 INTEGER, sells_h24 INTEGER,
                volume_h24_usd REAL, found INTEGER, pair_address TEXT,
                market_source TEXT,
                market_source_ts TEXT,
                pairing_status TEXT, target_token_mint TEXT
            );
            CREATE TABLE token_lifecycle_observations (
                snapshot_id INTEGER, mint TEXT, launchpad TEXT, status TEXT,
                observed_at TEXT, source TEXT, migration_signature TEXT,
                destination_pool TEXT, evidence_json TEXT
            );
        """)
        self.connection.execute(
            "INSERT INTO pools(pool_address,mint,first_seen_at) VALUES (?,?,?)",
            (self.pool, self.mint, self.now),
        )
        self.connection.execute(
            """INSERT INTO snapshots
            (id,mint,ts,liquidity_usd,market_cap_usd,buys_h24,sells_h24,
             volume_h24_usd,found,pair_address,market_source,
             market_source_ts,pairing_status,target_token_mint)
            VALUES (1,?,?,?,?,?,?,?,1,?,'solana_tracker',?,
                    'verified_exact_mint',?)""",
            (
                self.mint, self.now, 12_000.0, 30_000.0, 1, 1,
                600.0,
                self.pool, self.now, self.mint,
            ),
        )
        signature = "migration-signature"
        evidence = {
            "pumpportal_migration_event": True,
            "event": {
                "txType": "migrate", "mint": self.mint,
                "signature": signature, "pool": self.pool,
            },
            "received_at": self.now,
        }
        self.connection.execute(
            """INSERT INTO token_lifecycle_observations
            VALUES (1,?,'pump.fun','MIGRATED_CONFIRMED',?,'pumpportal',?,?,?)""",
            (self.mint, self.now, signature, self.pool, json.dumps(evidence)),
        )
        candidates = rugcheck_logger.select_candidates(
            self.connection, rugcheck_logger.load_rule()["conditions"]
        )
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0]["known_pool_addresses"], [self.pool])
        self.connection.execute(
            "UPDATE snapshots SET volume_h24_usd=599 WHERE id=1"
        )
        self.assertEqual(
            rugcheck_logger.select_candidates(
                self.connection, rugcheck_logger.load_rule()["conditions"]
            ),
            [],
        )
        self.connection.execute(
            "UPDATE snapshots SET volume_h24_usd=600 WHERE id=1"
        )
        evidence = rugcheck_logger.lp_lock_evidence(
            self._report(), self.mint, self.now, self.now,
            candidates[0]["known_pool_addresses"], True,
        )
        self.assertEqual(evidence["markets"][0]["pool_attribution_status"],
                         "matches_hunter_observed_pool")
        self.connection.execute(
            """INSERT INTO candidate_tracking_exclusions
            (mint,excluded_at,snapshot_id,failed_criteria_json)
            VALUES (?,?,?,?)""",
            (self.mint, self.now, 1, "{}"),
        )
        self.assertEqual(
            rugcheck_logger.select_candidates(
                self.connection, rugcheck_logger.load_rule()["conditions"]
            ),
            [],
        )

    def test_invalid_pool_and_lp_asset_identities_are_distinguished(self):
        report = self._report()
        report["markets"][0]["mintLP"] = "not-a-solana-key"
        report["markets"][1].update({"mintA": self.mint, "pubkey": "bad-pool"})
        evidence = rugcheck_logger.lp_lock_evidence(
            report, self.mint, report["updatedAt"], self.now,
            known_pool_addresses=[self.pool],
        )
        self.assertEqual(len(evidence["markets"]), 1)
        self.assertEqual(evidence["malformed_market_count"], 2)
        self.assertEqual(evidence["markets"][0]["lp_asset_identity_status"],
                         "invalid_address_format")
        self.assertEqual(evidence["markets"][0]["verification_status"],
                         "provider_claim_not_on_chain_verified")

    def test_source_timestamp_states_are_explicit_without_invented_age_cutoff(self):
        report = self._report()
        report.pop("updatedAt")
        missing = rugcheck_logger.lp_lock_evidence(
            report, self.mint, observed_at=self.now,
            known_pool_addresses=[self.pool],
        )
        self.assertEqual(missing["source_timestamp_status"], "missing")
        self.assertEqual(missing["currentness_status"], "insufficient_timestamp")
        self.assertEqual(missing["markets"][0]["currentness_status"],
                         "insufficient_timestamp")

        report["updatedAt"] = None
        null = rugcheck_logger.lp_lock_evidence(
            report, self.mint, source_timestamp_field_present=True,
            observed_at=self.now, known_pool_addresses=[self.pool],
        )
        self.assertEqual(null["source_timestamp_status"], "null")

        report["updatedAt"] = "not-a-time"
        invalid = rugcheck_logger.lp_lock_evidence(
            report, self.mint, report["updatedAt"], self.now,
            known_pool_addresses=[self.pool],
        )
        self.assertEqual(invalid["source_timestamp_status"], "invalid")
        self.assertEqual(invalid["currentness_status"], "invalid_or_future_timestamp")

        report["updatedAt"] = "2020-01-01T00:00:00Z"
        old = rugcheck_logger.lp_lock_evidence(
            report, self.mint, report["updatedAt"], self.now,
            known_pool_addresses=[self.pool],
        )
        self.assertEqual(old["source_timestamp_status"], "timestamped_unbounded")
        self.assertEqual(old["currentness_status"], "unbounded_age")
        self.assertEqual(old["freshness_limit"],
                         "not_defined_by_published_full_report_contract")

    def test_future_timestamp_is_reported_as_not_current(self):
        report = self._report()
        evidence = rugcheck_logger.lp_lock_evidence(
            report, self.mint, "2999-01-01T00:00:00Z", self.now,
            known_pool_addresses=[self.pool],
        )
        self.assertEqual(evidence["source_timestamp_status"], "future")
        self.assertEqual(evidence["currentness_status"],
                         "invalid_or_future_timestamp")
        self.assertEqual(evidence["markets"][0]["currentness_status"],
                         "invalid_or_future_timestamp")

    def test_locker_type_label_and_multiple_pools_are_retained_without_burn_inference(self):
        report = self._report()
        report["markets"][0]["lp"].update({
            "lpUnlocked": 50,
            "lpTotalSupply": 1000,
        })
        report["lockers"][self.pool]["type"] = "burn"
        report["markets"].append({
            "pubkey": _key(7),
            "mintA": self.mint,
            "mintB": _key(8),
            "mintLP": _key(9),
            "lp": {"lpLocked": 5, "lpLockedPct": 1},
        })
        row = rugcheck_logger.make_check_row(
            self._candidate(20), 200, rugcheck_logger.report_values(report),
            report, "valid",
        )
        self._insert_observation(20, row)
        stored = self.connection.execute(
            "SELECT report_json,lp_lock_evidence_json FROM security_observations "
            "WHERE snapshot_id=20"
        ).fetchone()
        self.assertEqual(json.loads(stored["report_json"]), report)
        evidence = json.loads(stored["lp_lock_evidence_json"])
        self.assertEqual(evidence["burn_status"],
                         "unsupported_no_verified_burn_evidence")
        self.assertEqual(len(evidence["markets"]), 2)
        self.assertNotIn("aggregate_locked_amount", evidence)
        self.assertEqual(evidence["markets"][0]["burn_status"], "unsupported")
        self.assertEqual(json.loads(stored["report_json"])["lockers"][self.pool]["type"],
                         "burn")

    def test_complete_decoded_report_and_lock_evidence_persist_unchanged(self):
        report = self._report()
        with patch("app.rugcheck_logger.pace_request", return_value=5.0):
            status, values, succeeded, _limits, _request_at, decoded, parse_status, _error_info = (
                rugcheck_logger.fetch_report(_Client(report), self.mint, None)
            )
        self.assertEqual(status, 200)
        self.assertTrue(succeeded)
        self.assertIsNotNone(values)
        self.assertEqual(parse_status, "valid")
        row = rugcheck_logger.make_check_row(
            self._candidate(1), status, values, decoded, parse_status
        )
        self._insert_observation(1, row)
        stored = self.connection.execute(
            "SELECT report_json,report_parse_status,lp_lock_evidence_json,"
            "authority_evidence_json "
            "FROM security_observations WHERE snapshot_id=1"
        ).fetchone()
        self.assertEqual(json.loads(stored["report_json"]), report)
        self.assertEqual(stored["report_parse_status"], "valid")
        evidence = json.loads(stored["lp_lock_evidence_json"])
        self.assertEqual(evidence["source_timestamp"], report["updatedAt"])
        self.assertEqual(evidence["markets"][0]["pool_address"], self.pool)
        self.assertEqual(
            evidence["markets"][0]["lock_status"], "provider_reported_nonzero_value"
        )
        self.assertEqual(evidence["malformed_market_count"], 1)
        authority = json.loads(stored["authority_evidence_json"])
        self.assertEqual(authority["source_kind"], "provider_reported")
        self.assertEqual(authority["requested_mint"], self.mint)
        self.assertEqual(authority["mint_authority"]["status"], "unknown")
        self.assertEqual(authority["freeze_authority"]["status"], "unknown")

    def test_report_authority_values_are_persisted_as_provider_claims(self):
        report = self._report()
        report.update({
            "tokenProgram": "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb",
            "mintAuthority": _base58_encode(bytes(range(32))),
            "freezeAuthority": None,
            "unknownAuthorityField": {"nested": None, "flag": False},
        })
        row = rugcheck_logger.make_check_row(
            self._candidate(9), 200, rugcheck_logger.report_values(report),
            report, "valid",
        )
        self._insert_observation(9, row)
        stored = self.connection.execute(
            "SELECT report_json,authority_evidence_json FROM security_observations "
            "WHERE snapshot_id=9"
        ).fetchone()
        self.assertEqual(json.loads(stored["report_json"]), report)
        evidence = json.loads(stored["authority_evidence_json"])
        self.assertEqual(evidence["reported_token_program"], report["tokenProgram"])
        self.assertEqual(evidence["verification_status"], "provider_reported_not_on_chain_verified")
        self.assertEqual(evidence["mint_authority"], {
            "status": "provider_reported_present",
            "address": report["mintAuthority"],
        })
        self.assertEqual(evidence["freeze_authority"], {
            "status": "unknown", "address": None,
            "parse_status": "null_value_semantics_unverified",
        })

    def test_invalid_decoded_payload_is_preserved_but_stays_invalid(self):
        report = {"unknown": {"null": None, "boolean": False, "nested": [1, 2]}}
        with patch("app.rugcheck_logger.pace_request", return_value=5.0):
            status, values, succeeded, _limits, _request_at, decoded, parse_status, _error_info = (
                rugcheck_logger.fetch_report(_Client(report), self.mint, None)
            )
        self.assertEqual(status, 200)
        self.assertFalse(succeeded)
        self.assertIsNone(values)
        self.assertEqual(parse_status, "invalid_payload")
        row = rugcheck_logger.make_check_row(
            self._candidate(2), status, values, decoded, parse_status
        )
        self._insert_observation(2, row)
        stored = self.connection.execute(
            "SELECT report_json,report_parse_status FROM security_observations "
            "WHERE snapshot_id=2"
        ).fetchone()
        self.assertEqual(json.loads(stored["report_json"]), report)
        self.assertEqual(stored["report_parse_status"], "invalid_payload")

    def test_non_object_decoded_json_is_retained_and_not_treated_as_a_report(self):
        for snapshot_id, report in enumerate((None, [None, True, {"future": 1}]), 10):
            with self.subTest(payload_type=type(report).__name__):
                with patch("app.rugcheck_logger.pace_request", return_value=5.0):
                    status, values, succeeded, *_rest, decoded, parse_status, _error_info = (
                        rugcheck_logger.fetch_report(
                            _Client(report), self.mint, None
                        )
                    )
                self.assertEqual(status, 200)
                self.assertIsNone(values)
                self.assertFalse(succeeded)
                self.assertEqual(parse_status, "invalid_payload")
                row = rugcheck_logger.make_check_row(
                    self._candidate(snapshot_id),
                    status,
                    values,
                    decoded,
                    parse_status,
                )
                self._insert_observation(snapshot_id, row)
                stored = self.connection.execute(
                    "SELECT report_json,report_parse_status FROM "
                    "security_observations WHERE snapshot_id=?",
                    (snapshot_id,),
                ).fetchone()
                self.assertEqual(json.loads(stored["report_json"]), report)
                self.assertEqual(stored["report_parse_status"], "invalid_payload")

    def test_undecodable_http_200_is_distinct_from_decoded_invalid_json(self):
        with patch("app.rugcheck_logger.pace_request", return_value=5.0):
            status, values, succeeded, *_rest, report, parse_status, _error_info = (
                rugcheck_logger.fetch_report(_InvalidJsonClient(), self.mint, None)
            )
        self.assertEqual(status, 200)
        self.assertIsNone(values)
        self.assertFalse(succeeded)
        self.assertIsNone(report)
        self.assertEqual(parse_status, "invalid_json")

    def test_failed_refresh_keeps_prior_report_and_duplicate_insert_is_idempotent(self):
        report = self._report()
        good = rugcheck_logger.make_check_row(
            self._candidate(3), 200, rugcheck_logger.report_values(report), report, "valid"
        )
        self._insert_observation(3, good)
        failed = rugcheck_logger.make_check_row(
            self._candidate(4), 503, None, None, "not_attempted"
        )
        self._insert_observation(4, failed)
        self._insert_observation(3, good)
        rows = self.connection.execute(
            "SELECT snapshot_id,report_json,lp_lock_evidence_json "
            "FROM security_observations ORDER BY snapshot_id"
        ).fetchall()
        self.assertEqual(len(rows), 2)
        self.assertEqual(json.loads(rows[0]["report_json"]), report)
        self.assertIsNotNone(rows[0]["lp_lock_evidence_json"])
        self.assertIsNone(rows[1]["report_json"])
        self.assertIsNone(rows[1]["lp_lock_evidence_json"])

    def test_logger_schema_migration_is_idempotent_and_keeps_old_report(self):
        legacy_path = Path(self.tempdir.name) / "legacy-security.db"
        legacy = sqlite3.connect(legacy_path)
        try:
            legacy.execute("""CREATE TABLE security_observations (
                id INTEGER PRIMARY KEY,
                snapshot_id INTEGER NOT NULL UNIQUE,
                mint TEXT NOT NULL,
                observed_at TEXT NOT NULL,
                report_json TEXT
            )""")
            legacy.execute(
                "INSERT INTO security_observations "
                "(snapshot_id,mint,observed_at,report_json) VALUES (1,?,?,?)",
                (self.mint, self.now, '{"old":true}'),
            )
            legacy.commit()
        finally:
            legacy.close()

        with patch("app.rugcheck_logger.DB_PATH", legacy_path):
            rugcheck_logger.initialize_schema()

        with patch("app.rugcheck_logger.DB_PATH", legacy_path):
            connection = rugcheck_logger.open_database()
            connection.close()
            connection = rugcheck_logger.open_database()
        try:
            columns = {
                row[1] for row in connection.execute(
                    "PRAGMA table_info(security_observations)"
                )
            }
            self.assertTrue({
                "report_parse_status", "lp_lock_evidence_json",
                "error_category", "error_details",
            }.issubset(columns))
            self.assertEqual(
                connection.execute(
                    "SELECT report_json FROM security_observations WHERE snapshot_id=1"
                ).fetchone()[0],
                '{"old":true}',
            )
        finally:
            connection.close()


if __name__ == "__main__":
    unittest.main()
