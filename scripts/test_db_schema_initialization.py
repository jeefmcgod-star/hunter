import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from app import db


def reinitialize_schema(connection):
    with db.coordinate_database_writes(
        connection,
        component="test_schema",
        operation="reinitialize_schema",
    ):
        db._initialize_connection_schema(connection)


class DatabaseSchemaInitializationTests(unittest.TestCase):
    def test_groq_quota_runtime_migration_preserves_legacy_rows_unattributed(self):
        connection = sqlite3.connect(":memory:")
        try:
            connection.executescript("""
                CREATE TABLE groq_model_request_budget (
                    request_id TEXT PRIMARY KEY,model TEXT NOT NULL,
                    reserved_tokens INTEGER NOT NULL,actual_tokens INTEGER,
                    request_status TEXT NOT NULL,created_at TEXT NOT NULL);
                CREATE TABLE groq_key_health (
                    key_id TEXT PRIMARY KEY,cooldown_until TEXT,
                    failure_count INTEGER NOT NULL DEFAULT 0,last_status INTEGER,
                    last_error_type TEXT,updated_at TEXT NOT NULL);
                CREATE TABLE groq_model_rate_limit_state (
                    model TEXT PRIMARY KEY,cooldown_until TEXT NOT NULL,
                    updated_at TEXT NOT NULL);
                INSERT INTO groq_model_request_budget VALUES (
                    'legacy-row','model-a',777,777,'completed',
                    '2026-10-20T00:00:00+00:00');
            """)
            from app.groq_key_manager import ensure_quota_schema, key_id
            ensure_quota_schema(connection)
            self.assertEqual(
                connection.execute(
                    "SELECT key_id,organization_id,reserved_tokens "
                    "FROM groq_model_request_budget WHERE request_id='legacy-row'"
                ).fetchone(),
                (None, None, 777),
            )
            from app.groq_key_manager import _model_budget_retry_at
            with patch.dict("os.environ", {
                "GROQ_RPM_LIMIT": "100",
                "GROQ_TPM_LIMIT": "1000",
                "GROQ_RPD_LIMIT": "100",
                "GROQ_TPD_LIMIT": "1000",
            }):
                self.assertIsNone(
                    _model_budget_retry_at(
                        connection, "model-a", 500, "new-key"
                    )
                )
            self.assertEqual(key_id("new-key").__len__(), 20)
        finally:
            connection.close()

    def test_callout_thesis_recovery_column_is_added_idempotently(self):
        connection = sqlite3.connect(":memory:")
        try:
            db.initialize_callout_schema(connection)
            for callout_id, delivery_status in ((1, "queued"), (2, "sent")):
                connection.execute(
                    """INSERT INTO test_only_callouts
                    (id,mint,stage,snapshot_id,callout_ts,
                     decision_features_json,assessment_json,delivery_status,
                     created_at,updated_at)
                    VALUES (?,?,'post-migration',?,?, '{}','{}',?,?,?)""",
                    (
                        callout_id,
                        f"legacy-{callout_id}",
                        callout_id,
                        "2026-01-01T00:00:00+00:00",
                        delivery_status,
                        "2026-01-01T00:00:00+00:00",
                        "2026-01-01T00:00:00+00:00",
                    ),
                )
            connection.execute(
                "ALTER TABLE callout_thesis_jobs DROP COLUMN recovery_count"
            )
            connection.execute(
                "ALTER TABLE test_only_callout_thesis_jobs "
                "DROP COLUMN recovery_count"
            )
            connection.execute(
                "ALTER TABLE test_only_callouts "
                "DROP COLUMN thesis_message_updated"
            )
            connection.execute(
                "ALTER TABLE test_only_callouts "
                "DROP COLUMN access_mention_error"
            )
            connection.execute(
                "ALTER TABLE test_only_callouts "
                "DROP COLUMN access_mention_status"
            )
            connection.commit()
            db.initialize_callout_schema(connection)
            columns = {
                row[1]
                for row in connection.execute(
                    "PRAGMA table_info(callout_thesis_jobs)"
                )
            }
            self.assertIn("recovery_count", columns)
            test_only_job_columns = {
                row[1]
                for row in connection.execute(
                    "PRAGMA table_info(test_only_callout_thesis_jobs)"
                )
            }
            test_only_callout_columns = {
                row[1]
                for row in connection.execute(
                    "PRAGMA table_info(test_only_callouts)"
                )
            }
            self.assertIn("recovery_count", test_only_job_columns)
            self.assertIn("thesis_message_updated", test_only_callout_columns)
            self.assertIn("access_mention_status", test_only_callout_columns)
            self.assertIn("access_mention_error", test_only_callout_columns)
            self.assertEqual(
                connection.execute(
                    """SELECT id,access_mention_status FROM test_only_callouts
                    ORDER BY id"""
                ).fetchall(),
                [(1, "pending"), (2, "sent")],
            )
            db.initialize_callout_schema(connection)
            self.assertEqual(
                sum(
                    row[1] == "recovery_count"
                    for row in connection.execute(
                        "PRAGMA table_info(callout_thesis_jobs)"
                    )
                ),
                1,
            )
            self.assertEqual(
                sum(
                    row[1] == "recovery_count"
                    for row in connection.execute(
                        "PRAGMA table_info(test_only_callout_thesis_jobs)"
                    )
                ),
                1,
            )
        finally:
            connection.close()

    def test_legacy_candidate_exclusions_remain_permanent_after_migration(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "legacy-exclusions.db"
            legacy = sqlite3.connect(database_path)
            try:
                legacy.execute("""CREATE TABLE candidate_tracking_exclusions (
                    mint TEXT PRIMARY KEY, excluded_at TEXT NOT NULL,
                    snapshot_id INTEGER NOT NULL,
                    failed_criteria_json TEXT NOT NULL
                )""")
                legacy.execute(
                    """INSERT INTO candidate_tracking_exclusions
                    VALUES ('keep-mint','2026-01-01T00:00:00+00:00',7,'{}')"""
                )
                legacy.commit()
            finally:
                legacy.close()

            connection = db.connect(database_path)
            try:
                row = connection.execute(
                    """SELECT mint,snapshot_id,exclusion_type
                    FROM candidate_tracking_exclusions"""
                ).fetchone()
                self.assertEqual(tuple(row), ("keep-mint", 7, "permanent"))
                reinitialize_schema(connection)
                self.assertEqual(
                    connection.execute(
                        """SELECT COUNT(*) FROM candidate_tracking_exclusions
                        WHERE exclusion_type='permanent'"""
                    ).fetchone()[0],
                    1,
                )
            finally:
                connection.close()

    def test_security_evidence_columns_are_added_idempotently_without_rewriting_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "legacy-security.db"
            legacy = sqlite3.connect(database_path)
            try:
                legacy.execute("""CREATE TABLE security_observations (
                    snapshot_id INTEGER PRIMARY KEY,
                    mint TEXT NOT NULL,
                    observed_at TEXT NOT NULL,
                    report_json TEXT
                )""")
                legacy.execute(
                    "INSERT INTO security_observations VALUES (7,'KeepMint','observed','{\"keep\":true}')"
                )
                legacy.commit()
            finally:
                legacy.close()

            connection = db.connect(database_path)
            try:
                expected = (
                    "report_parse_status", "lp_lock_evidence_json",
                    "authority_evidence_json", "report_semantic_status",
                    "report_freshness_status", "report_validation_json",
                    "source_timestamp_field",
                )
                columns = {
                    row[1]
                    for row in connection.execute(
                        "PRAGMA table_info(security_observations)"
                    )
                }
                self.assertTrue(set(expected).issubset(columns))
                row = connection.execute(
                    "SELECT snapshot_id,mint,observed_at,report_json "
                    "FROM security_observations WHERE snapshot_id=7"
                ).fetchone()
                self.assertEqual(
                    tuple(row), (7, "KeepMint", "observed", '{"keep":true}')
                )
                reinitialize_schema(connection)
                repeated_columns = {
                    row[1]
                    for row in connection.execute(
                        "PRAGMA table_info(security_observations)"
                    )
                }
                self.assertTrue(set(expected).issubset(repeated_columns))
                self.assertEqual(
                    connection.execute(
                        "SELECT COUNT(*) FROM security_observations"
                    ).fetchone()[0],
                    1,
                )
            finally:
                connection.close()

    def test_lifecycle_job_retry_columns_are_added_without_rewriting_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "legacy-lifecycle-jobs.db"
            legacy = sqlite3.connect(database_path)
            try:
                legacy.execute("""CREATE TABLE token_lifecycle_jobs (
                    snapshot_id INTEGER PRIMARY KEY, mint TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'queued',
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
                )""")
                legacy.execute(
                    "INSERT INTO token_lifecycle_jobs VALUES (7,'KeepMint','processing','created','updated')"
                )
                legacy.commit()
            finally:
                legacy.close()

            connection = db.connect(database_path)
            try:
                columns = {
                    row[1]
                    for row in connection.execute(
                        "PRAGMA table_info(token_lifecycle_jobs)"
                    )
                }
                row = connection.execute(
                    """SELECT snapshot_id,mint,status,attempts,
                              next_attempt_at,last_error,created_at,updated_at
                    FROM token_lifecycle_jobs WHERE snapshot_id=7"""
                ).fetchone()
                self.assertTrue(
                    {"attempts", "next_attempt_at", "last_error"}.issubset(columns)
                )
                self.assertEqual(
                    tuple(row),
                    (7, "KeepMint", "processing", 0, None, None, "created", "updated"),
                )
            finally:
                connection.close()

    def test_fresh_schema_does_not_create_retired_provider_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            connection = db.connect(Path(directory) / "fresh-schema.db")
            try:
                tables = {
                    row[0] for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
                self.assertNotIn("mobula_observations", tables)
                self.assertNotIn("mobula_fields", tables)
                self.assertNotIn("lp_verification_observations", tables)
                self.assertIn("ml_candidate_evaluations", tables)
                self.assertIn("ml_candidate_outcomes", tables)
                self.assertIn("ml_model_runs", tables)
                self.assertIn("ml_shadow_predictions", tables)
                self.assertIn("ml_pipeline_state", tables)
                self.assertNotIn("helius_transactions", tables)
                self.assertNotIn("wallet_features", tables)
                self.assertNotIn("migration_observations", tables)
                self.assertIn("pumpportal_migration_event_inbox", tables)
                self.assertIn("pumpportal_connection_events", tables)
                self.assertIn("solana_tracker_token_info_observations", tables)
                columns = {
                    row[1] for row in connection.execute(
                        "PRAGMA table_info(solana_tracker_token_info_observations)"
                    )
                }
                self.assertIn("token_profile_json", columns)
            finally:
                connection.close()

    def test_legacy_token_info_table_adds_profile_column_without_rewriting_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "legacy-token-info.db"
            legacy = sqlite3.connect(database_path)
            try:
                legacy.execute("""CREATE TABLE
                    solana_tracker_token_info_observations (
                        id INTEGER PRIMARY KEY,
                        mint TEXT NOT NULL,
                        snapshot_id INTEGER,
                        observed_at TEXT NOT NULL,
                        status TEXT NOT NULL,
                        risk_fee_total REAL,
                        risk_fees_json TEXT,
                        error TEXT
                    )""")
                legacy.execute(
                    """INSERT INTO solana_tracker_token_info_observations
                    VALUES (1,'KeepMint',7,'observed','success',12.5,
                            '{"total":12.5}',NULL)"""
                )
                legacy.commit()
            finally:
                legacy.close()

            connection = db.connect(database_path)
            try:
                columns = {
                    row[1] for row in connection.execute(
                        "PRAGMA table_info(solana_tracker_token_info_observations)"
                    )
                }
                self.assertIn("token_profile_json", columns)
                row = connection.execute(
                    """SELECT mint,snapshot_id,status,risk_fee_total,
                              risk_fees_json,token_profile_json
                    FROM solana_tracker_token_info_observations WHERE id=1"""
                ).fetchone()
                self.assertEqual(
                    tuple(row),
                    ("KeepMint", 7, "success", 12.5, '{"total":12.5}', None),
                )
            finally:
                connection.close()

    def test_legacy_pumpportal_events_are_copied_into_the_durable_inbox(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "legacy-pumpportal.db"
            legacy = sqlite3.connect(database_path)
            try:
                legacy.execute("""CREATE TABLE pumpportal_migration_events (
                    signature TEXT PRIMARY KEY,
                    mint TEXT NOT NULL,
                    pool TEXT NOT NULL,
                    received_at TEXT NOT NULL,
                    event_json TEXT NOT NULL
                )""")
                legacy.execute(
                    """INSERT INTO pumpportal_migration_events
                    VALUES ('legacy-signature','legacy-mint','legacy-pool',
                            '2026-10-15T12:00:00+00:00','{"txType":"migrate"}')"""
                )
                legacy.commit()
            finally:
                legacy.close()

            connection = db.connect(database_path)
            try:
                row = connection.execute(
                    """SELECT event_id,signature,mint,pool,received_at,event_json,
                              processing_status
                    FROM pumpportal_migration_event_inbox"""
                ).fetchone()
                self.assertEqual(
                    tuple(row),
                    (
                        "legacy-signature",
                        "legacy-signature",
                        "legacy-mint",
                        "legacy-pool",
                        "2026-10-15T12:00:00+00:00",
                        '{"txType":"migrate"}',
                        "pending",
                    ),
                )
            finally:
                connection.close()

    def test_legacy_migration_observations_are_preserved(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "legacy-migration.db"
            legacy = sqlite3.connect(database_path)
            try:
                legacy.execute("""CREATE TABLE migration_observations (
                    snapshot_id INTEGER PRIMARY KEY,
                    mint TEXT NOT NULL,
                    observed_at TEXT NOT NULL,
                    from_dex_id TEXT,
                    to_dex_id TEXT,
                    from_pair_address TEXT,
                    to_pair_address TEXT,
                    evidence_json TEXT NOT NULL
                )""")
                legacy.execute(
                    """INSERT INTO migration_observations
                    VALUES (7,'KeepMint','observed','old-source','old-destination',
                            'old-pair','old-pair-2','{"keep":true}')"""
                )
                legacy.commit()
            finally:
                legacy.close()

            connection = db.connect(database_path)
            try:
                row = connection.execute(
                    """SELECT snapshot_id,mint,observed_at,from_dex_id,to_dex_id,
                              from_pair_address,to_pair_address,evidence_json
                    FROM migration_observations WHERE snapshot_id=7"""
                ).fetchone()
                self.assertEqual(
                    tuple(row),
                    (
                        7, "KeepMint", "observed", "old-source",
                        "old-destination", "old-pair", "old-pair-2",
                        '{"keep":true}',
                    ),
                )
            finally:
                connection.close()

    def test_legacy_provider_tables_are_preserved_but_not_created(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "legacy-provider-schema.db"
            legacy = sqlite3.connect(database_path)
            try:
                legacy.executescript("""
                    CREATE TABLE mobula_observations (id INTEGER PRIMARY KEY, note TEXT);
                    CREATE TABLE mobula_fields (observation_id INTEGER, note TEXT);
                    INSERT INTO mobula_observations VALUES (7, 'keep');
                    INSERT INTO mobula_fields VALUES (7, 'keep');
                """)
                legacy.commit()
            finally:
                legacy.close()
            connection = db.connect(database_path)
            try:
                db.run_write_transaction(
                    connection,
                    "insert_existing_candidate",
                    lambda: connection.execute(
                        "INSERT INTO candidates (mint,first_seen_at) VALUES (?,?)",
                        ("ExistingMint", "2026-01-01T00:00:00Z"),
                    ),
                    component="test",
                )
                reinitialize_schema(connection)
                tables = {
                    row[0] for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
                self.assertIn("mobula_observations", tables)
                self.assertIn("mobula_fields", tables)
                self.assertEqual(
                    connection.execute(
                        "SELECT first_seen_at FROM candidates WHERE mint='ExistingMint'"
                    ).fetchone()[0],
                    "2026-01-01T00:00:00Z",
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT note FROM mobula_observations WHERE id=7"
                    ).fetchone()[0],
                    "keep",
                )
                self.assertEqual(
                    connection.execute(
                        "SELECT note FROM mobula_fields WHERE observation_id=7"
                    ).fetchone()[0],
                    "keep",
                )
            finally:
                connection.close()

    def test_transient_sqlite_lock_retries_schema_initialization(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "retry.db"
            initialize = db._initialize_connection_schema
            attempts = 0

            def fail_once(connection):
                nonlocal attempts
                attempts += 1
                if attempts == 1:
                    raise sqlite3.OperationalError("database is locked")
                initialize(connection)

            with patch.object(db, "_initialize_connection_schema", fail_once):
                connection = db.connect(database_path)
            try:
                self.assertGreaterEqual(attempts, 2)
                self.assertEqual(
                    connection.execute("PRAGMA quick_check").fetchone()[0],
                    "ok",
                )
                self.assertEqual(
                    connection.execute("PRAGMA busy_timeout").fetchone()[0],
                    db.SQLITE_RUNTIME_BUSY_TIMEOUT_MS,
                )
            finally:
                connection.close()

    def test_reuses_process_schema_bootstrap_without_reacquiring_file_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "cached-bootstrap.db"
            connection = db.connect(database_path)
            connection.close()

            with patch.object(
                db,
                "_schema_initialization_lock",
                side_effect=AssertionError(
                    "A runtime connection must not repeat schema bootstrap."
                ),
            ):
                connection = db.connect(database_path)
                try:
                    self.assertEqual(
                        connection.execute("PRAGMA quick_check").fetchone()[0],
                        "ok",
                    )
                    self.assertEqual(
                        connection.execute("PRAGMA busy_timeout").fetchone()[0],
                        db.SQLITE_RUNTIME_BUSY_TIMEOUT_MS,
                    )
                finally:
                    connection.close()

    def test_runtime_connection_never_initializes_schema(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "runtime-only.db"
            connection = db.connect(database_path)
            connection.close()

            with patch.object(
                db,
                "_schema_initialization_lock",
                side_effect=AssertionError(
                    "A runtime connection must not initialize schema."
                ),
            ):
                connection = db.connect_runtime(
                    database_path, validate_schema=False
                )
                try:
                    self.assertEqual(
                        connection.execute("PRAGMA quick_check").fetchone()[0],
                        "ok",
                    )
                finally:
                    connection.close()

    def test_runtime_connection_requires_groq_quota_schema(self):
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "missing-quota-schema.db"
            connection = db.connect(database_path)
            connection.close()
            connection = sqlite3.connect(database_path)
            try:
                connection.execute("DROP TABLE groq_quota_reservations")
                connection.commit()
            finally:
                connection.close()

            with self.assertRaisesRegex(
                RuntimeError, "groq_quota_reservations"
            ):
                db.connect_runtime(database_path)

    def test_concurrent_processes_initialize_the_same_database(self):
        project_root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as directory:
            database_path = Path(directory) / "concurrent.db"
            code = (
                "import sys; from app.db import connect; "
                "connection = connect(sys.argv[1]); "
                "connection.close()"
            )
            processes = [
                subprocess.Popen(
                    [sys.executable, "-c", code, str(database_path)],
                    cwd=project_root,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                for _ in range(2)
            ]
            results = [process.communicate(timeout=90) for process in processes]
            self.assertEqual(
                [process.returncode for process in processes],
                [0, 0],
                msg="\n".join(
                    f"stdout:\n{stdout}\nstderr:\n{stderr}"
                    for stdout, stderr in results
                ),
            )
            connection = sqlite3.connect(database_path)
            try:
                self.assertEqual(
                    connection.execute("PRAGMA quick_check").fetchone()[0],
                    "ok",
                )
            finally:
                connection.close()


if __name__ == "__main__":
    unittest.main()
