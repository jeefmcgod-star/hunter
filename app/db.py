import errno
import logging
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from pathlib import Path

if os.name == "nt":
    import msvcrt
else:
    import fcntl


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DB_PATH = ROOT / "data" / "hunter.db"
configured_db_path = os.getenv("HUNTER_DB_PATH", "").strip()
DB_PATH = (
    Path(configured_db_path).expanduser()
    if configured_db_path else DEFAULT_DB_PATH
)
if not DB_PATH.is_absolute():
    DB_PATH = ROOT / DB_PATH
DB_PATH = DB_PATH.resolve()
SCHEMA_LOCK_TIMEOUT_SECONDS = 60
SQLITE_BUSY_TIMEOUT_MS = 1000
SQLITE_RUNTIME_BUSY_TIMEOUT_MS = 500
SCHEMA_BOOTSTRAPPED_ENV = "HUNTER_SCHEMA_BOOTSTRAPPED"
_BOOTSTRAPPED_DATABASE_PATHS = set()
_BOOTSTRAP_GUARD = threading.RLock()
_SCHEMA_INITIALIZATION_MUTEX = threading.RLock()
LOGGER = logging.getLogger(__name__)


def is_sqlite_lock_error(error):
    """Return whether an SQLite error is a retryable lock conflict."""
    if not isinstance(error, sqlite3.OperationalError):
        return False
    code = getattr(error, "sqlite_errorcode", None)
    if isinstance(code, int):
        return (code & 0xFF) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
    message = str(error).lower()
    return "database is locked" in message or "database is busy" in message


def run_write_transaction(
    connection, operation, callback, *, component, max_attempts=4,
    base_delay=0.05,
):
    """Run an idempotent write unit with bounded retry on transient locks.

    The callback must contain only database work and must be safe to repeat
    after rollback. Callers should keep non-database side effects outside it.
    """
    if not isinstance(max_attempts, int) or max_attempts < 1:
        raise ValueError("max_attempts must be a positive integer")
    for attempt in range(1, max_attempts + 1):
        nested = connection.in_transaction
        savepoint = f"hunter_write_{threading.get_ident()}_{attempt}"
        try:
            if nested:
                connection.execute(f"SAVEPOINT {savepoint}")
            else:
                connection.execute("BEGIN IMMEDIATE")
            result = callback()
            if nested:
                connection.execute(f"RELEASE SAVEPOINT {savepoint}")
            else:
                connection.commit()
            return result, attempt - 1
        except sqlite3.OperationalError as error:
            if nested and connection.in_transaction:
                try:
                    connection.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
                    connection.execute(f"RELEASE SAVEPOINT {savepoint}")
                except sqlite3.Error:
                    connection.rollback()
            elif connection.in_transaction:
                connection.rollback()
            if not is_sqlite_lock_error(error) or attempt == max_attempts:
                LOGGER.error(
                    "sqlite_write_failed component=%s operation=%s pid=%s "
                    "error=%s retry_count=%s/%s",
                    component, operation, os.getpid(), error,
                    attempt - 1, max_attempts - 1,
                )
                raise
            LOGGER.warning(
                "sqlite_write_retry component=%s operation=%s pid=%s "
                "error=%s retry_count=%s/%s",
                component, operation, os.getpid(), error,
                attempt, max_attempts - 1,
            )
            time.sleep(base_delay * (2 ** (attempt - 1)))
        except Exception:
            if nested and connection.in_transaction:
                try:
                    connection.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
                    connection.execute(f"RELEASE SAVEPOINT {savepoint}")
                except sqlite3.Error:
                    connection.rollback()
            elif connection.in_transaction:
                connection.rollback()
            raise
    raise RuntimeError("SQLite write retry loop ended unexpectedly")


def runtime_schema_is_bootstrapped():
    return os.getenv(SCHEMA_BOOTSTRAPPED_ENV) == "1"


def _validate_runtime_schema(connection):
    required_tables = {
        "candidates",
        "snapshots",
        "pools",
        "automatic_callouts",
        "token_checks",
        "security_observations",
        "candidate_tracking_exclusions",
        "pumpportal_migration_event_inbox",
        "pumpportal_token_creation_event_inbox",
        "mint_authority_observations",
        "pumpportal_connection_events",
        "callout_observation_watch_state",
        "tracked_kol_wallets",
        "kol_wallet_trade_observations",
        "kol_wallet_stream_state",
    }
    existing_tables = {
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    missing_tables = sorted(required_tables - existing_tables)
    if missing_tables:
        raise RuntimeError(
            "Hunter runtime schema is incomplete; run the supervised "
            "schema bootstrap before starting services. Missing tables: "
            f"{', '.join(missing_tables)}."
        )




@contextmanager
def _schema_initialization_file_lock(database_path):
    lock_path = Path(f"{database_path}.schema.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a+b") as lock_file:
        lock_file.seek(0, 2)
        if lock_file.tell() == 0:
            lock_file.write(b"\0")
            lock_file.flush()
        deadline = time.monotonic() + SCHEMA_LOCK_TIMEOUT_SECONDS
        while True:
            try:
                lock_file.seek(0)
                if os.name == "nt":
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except OSError as error:
                if error.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                    raise
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"Timed out waiting for schema initialization lock: "
                        f"{lock_path}"
                    ) from error
                time.sleep(min(0.05, remaining))
        try:
            yield
        finally:
            lock_file.seek(0)
            if os.name == "nt":
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)


@contextmanager
def _schema_initialization_lock(database_path):
    """Coordinate schema changes across threads and across processes."""
    with _SCHEMA_INITIALIZATION_MUTEX:
        with _schema_initialization_file_lock(database_path):
            yield


def initialize_solana_tracker_schema(connection):
    """Create only the active discovery and token-info scheduling tables."""
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS solana_tracker_discovery_state (
            id INTEGER PRIMARY KEY CHECK (        
id=1),
            last_attempt_at TEXT,
            next_attempt_at TEXT
        );
        CREATE TABLE IF NOT EXISTS solana_tracker_discovery_observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            observed_at TEXT NOT NULL,
            status TEXT NOT NULL,
            records_returned INTEGER NOT NULL DEFAULT 0,
            candidates_added INTEGER NOT NULL DEFAULT 0,
            candidates_seen INTEGER NOT NULL DEFAULT 0,
            malformed_records INTEGER NOT NULL DEFAULT 0,
            response_json TEXT,
            error TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_solana_tracker_discovery_time
            ON solana_tracker_discovery_observations(observed_at,id);
        """
    )
    discovery_columns = {
        row[1]
        for row in connection.execute(
            "PRAGMA table_info(solana_tracker_discovery_state)"
        )
    }
    if "next_attempt_at" not in discovery_columns:
        connection.execute(
            "ALTER TABLE solana_tracker_discovery_state "
            "ADD COLUMN next_attempt_at TEXT"
        )
    initialize_solana_tracker_token_info_schema(connection)


def initialize_solana_tracker_token_info_schema(connection):
    """Create bounded token-risk fee and authority evidence storage."""
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS solana_tracker_token_info_observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            mint TEXT NOT NULL,
            snapshot_id INTEGER,
            observed_at TEXT NOT NULL,
            status TEXT NOT NULL,
            risk_fee_total REAL,
            risk_fees_json TEXT,
            authority_status TEXT NOT NULL DEFAULT 'unknown',
            authority_evidence_json TEXT,
            bundler_status TEXT NOT NULL DEFAULT 'unknown',
            bundler_count INTEGER,
            bundler_total_balance REAL,
            bundler_total_percentage REAL,
            risk_bundlers_json TEXT,
            error TEXT
        );
        CREATE TABLE IF NOT EXISTS solana_tracker_token_info_schedule (
            mint TEXT PRIMARY KEY,
            last_attempt_at TEXT NOT NULL,
            next_attempt_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_sol_tracker_token_info_mint_time
            ON solana_tracker_token_info_observations(mint,observed_at DESC);
        CREATE INDEX IF NOT EXISTS idx_sol_tracker_token_info_next_attempt
            ON solana_tracker_token_info_schedule(next_attempt_at,mint);
        """
    )
    columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(solana_tracker_token_info_observations)"
        )
    }
    for column, definition in (
        ("authority_status", "TEXT NOT NULL DEFAULT 'unknown'"),
        ("authority_evidence_json", "TEXT"),
        ("bundler_status", "TEXT NOT NULL DEFAULT 'unknown'"),
        ("bundler_count", "INTEGER"),
        ("bundler_total_balance", "REAL"),
        ("bundler_total_percentage", "REAL"),
        ("risk_bundlers_json", "TEXT"),
    ):
        if column not in columns:
            connection.execute(
                "ALTER TABLE solana_tracker_token_info_observations "
                f"ADD COLUMN {column} {definition}"
            )


def initialize_kol_wallet_schema(connection):
    """Create storage for the configured wallet list, trades, and stream health."""
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS tracked_kol_wallets (
            address TEXT PRIMARY KEY, name TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS kol_wallet_trade_observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            mint TEXT NOT NULL, wallet TEXT NOT NULL,
            side TEXT NOT NULL CHECK(side IN ('buy','sell')),
            signature TEXT NOT NULL, provider_timestamp TEXT NOT NULL,
            received_at TEXT NOT NULL, token_amount REAL, volume_usd REAL,
            raw_json TEXT NOT NULL,
            UNIQUE(signature,wallet,mint,side)
        );
        CREATE INDEX IF NOT EXISTS idx_kol_trade_mint_time
            ON kol_wallet_trade_observations(mint,provider_timestamp DESC);
        CREATE TABLE IF NOT EXISTS kol_wallet_stream_state (
            id INTEGER PRIMARY KEY CHECK(id=1), status TEXT NOT NULL,
            connected_since TEXT, updated_at TEXT NOT NULL, last_error TEXT
        );
        """
    )


def initialize_mint_authority_schema(connection):
    """Store timestamped direct account reads independently per mint."""
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS mint_authority_observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            mint TEXT NOT NULL,
            source TEXT NOT NULL,
            observed_at TEXT NOT NULL,
            provider_timestamp TEXT,
            slot INTEGER,
            account_owner_program TEXT,
            token_program TEXT,
            mint_authority_address TEXT,
            mint_authority_status TEXT NOT NULL,
            freeze_authority_address TEXT,
            freeze_authority_status TEXT NOT NULL,
            verification_status TEXT NOT NULL,
            parse_status TEXT NOT NULL,
            account_space INTEGER,
            trailing_data_length_bytes INTEGER,
            evidence_json TEXT NOT NULL,
            raw_response_json TEXT,
            error TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_mint_authority_observations_mint_time
            ON mint_authority_observations(mint,observed_at DESC,id DESC);
        CREATE INDEX IF NOT EXISTS idx_mint_authority_observations_due
            ON mint_authority_observations(verification_status,observed_at);
        """
    )


def initialize_pumpportal_schema(connection):
    """Create the durable PumpPortal event inbox and connection history."""
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS pumpportal_migration_event_inbox (
            event_id TEXT PRIMARY KEY,
            signature TEXT,
            mint TEXT,
            pool TEXT,
            event_timestamp TEXT,
            received_at TEXT NOT NULL,
            event_json TEXT NOT NULL,
            processing_status TEXT NOT NULL,
            processed_at TEXT,
            matched_snapshot_id INTEGER,
            processing_error TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_pumpportal_event_inbox_pending
            ON pumpportal_migration_event_inbox(
                processing_status,received_at,event_id
            );
        CREATE INDEX IF NOT EXISTS idx_pumpportal_event_inbox_mint_pool
            ON pumpportal_migration_event_inbox(mint,pool,received_at);
        CREATE TABLE IF NOT EXISTS callout_snapshot_rechecks (
            snapshot_id INTEGER PRIMARY KEY,
            mint TEXT NOT NULL,
            reason TEXT NOT NULL,
            created_at TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at TEXT,
            last_error TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_callout_snapshot_rechecks_due
            ON callout_snapshot_rechecks(next_attempt_at,snapshot_id);
        CREATE TABLE IF NOT EXISTS pumpportal_connection_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_type TEXT NOT NULL,
            occurred_at TEXT NOT NULL,
            error_type TEXT,
            error_text TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_pumpportal_connection_events_time
            ON pumpportal_connection_events(occurred_at,id);
        CREATE TABLE IF NOT EXISTS pumpportal_token_creation_event_inbox (
            event_id TEXT PRIMARY KEY,
            mint TEXT NOT NULL,
            received_at TEXT NOT NULL,
            event_json TEXT NOT NULL,
            processing_status TEXT NOT NULL,
            processing_error TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_pumpportal_create_inbox_mint_time
            ON pumpportal_token_creation_event_inbox(mint,received_at);
        """
    )
    legacy_exists = connection.execute(
        """SELECT 1 FROM sqlite_master
        WHERE type='table' AND name='pumpportal_migration_events'"""
    ).fetchone()
    if legacy_exists:
        legacy_columns = {
            row[1] for row in connection.execute(
                "PRAGMA table_info(pumpportal_migration_events)"
            )
        }
        required = {"signature", "mint", "pool", "received_at", "event_json"}
        if required.issubset(legacy_columns):
            connection.execute(
                """INSERT OR IGNORE INTO pumpportal_migration_event_inbox
                (event_id,signature,mint,pool,received_at,event_json,
                 processing_status)
                SELECT signature,signature,mint,pool,received_at,event_json,
                       'pending'
                FROM pumpportal_migration_events
                WHERE signature IS NOT NULL AND signature!=''"""
            )
    columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(pumpportal_migration_event_inbox)"
        )
    }
    for column, definition in (
        ("discovery_attempts", "INTEGER NOT NULL DEFAULT 0"),
        ("next_discovery_at", "TEXT"),
        ("last_discovery_error", "TEXT"),
    ):
        if column not in columns:
            connection.execute(
                "ALTER TABLE pumpportal_migration_event_inbox "
                f"ADD COLUMN {column} {definition}"
            )


def _ensure_token_lifecycle_job_columns(connection):
    """Add retry metadata to lifecycle jobs without rewriting existing rows."""
    columns = {
        row[1]
        for row in connection.execute(
            "PRAGMA table_info(token_lifecycle_jobs)"
        )
    }
    for column, column_type in (
        ("attempts", "INTEGER NOT NULL DEFAULT 0"),
        ("next_attempt_at", "TEXT"),
        ("last_error", "TEXT"),
    ):
        if column not in columns:
            connection.execute(
                f"ALTER TABLE token_lifecycle_jobs ADD COLUMN {column} {column_type}"
            )


def initialize_callout_schema(connection):
    """Create additive automatic-callout state without altering Hunter data."""
    initialize_candidate_tracking_exclusion_schema(connection)
    initialize_solana_tracker_token_info_schema(connection)
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS automatic_callouts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            mint TEXT NOT NULL,
            stage TEXT NOT NULL,
            snapshot_id INTEGER NOT NULL,
            callout_ts TEXT NOT NULL,
            entry_mcap REAL,
            entry_price REAL,
            entry_liquidity_usd REAL,
            pair_address TEXT,
            dex_id TEXT,
            decision_features_json TEXT NOT NULL,
            assessment_json TEXT NOT NULL,
            narrative_status TEXT NOT NULL,
            delivery_status TEXT NOT NULL DEFAULT 'queued',
            discord_channel_id TEXT,
            discord_message_id TEXT,
            delivery_attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at TEXT,
            last_error TEXT,
            performance_cursor_snapshot_id INTEGER NOT NULL,
            peak_mcap REAL,
            peak_mcap_ts TEXT,
            peak_price REAL,
            peak_price_ts TEXT,
            peak_window_elapsed INTEGER NOT NULL DEFAULT 0,
            peak_message_updated INTEGER NOT NULL DEFAULT 0,
            outcome_config_json TEXT,
            outcome_status TEXT NOT NULL DEFAULT 'not_tracked',
            outcome_return_pct REAL,
            outcome_resolved_ts TEXT,
            outcome_message_updated INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE (mint, stage),
            UNIQUE (snapshot_id)
        );
        CREATE TABLE IF NOT EXISTS automatic_callout_scan_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            last_snapshot_id INTEGER NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS callout_eligibility_decisions (
            snapshot_id INTEGER PRIMARY KEY,
            mint TEXT NOT NULL,
            stage TEXT NOT NULL,
            decision_status TEXT NOT NULL,
            checks_json TEXT NOT NULL,
            evaluated_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_automatic_callouts_delivery
            ON automatic_callouts (delivery_status, next_attempt_at, id);
        CREATE INDEX IF NOT EXISTS idx_automatic_callouts_time
            ON automatic_callouts (callout_ts DESC);
        CREATE TABLE IF NOT EXISTS callout_snapshot_rechecks (
            snapshot_id INTEGER PRIMARY KEY,
            mint TEXT NOT NULL,
            reason TEXT NOT NULL,
            created_at TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at TEXT,
            last_error TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_callout_snapshot_rechecks_due
            ON callout_snapshot_rechecks(next_attempt_at,snapshot_id);
        CREATE TABLE IF NOT EXISTS token_lifecycle_observations (
            snapshot_id INTEGER PRIMARY KEY,
            mint TEXT NOT NULL,
            launchpad TEXT,
            status TEXT NOT NULL,
            observed_at TEXT NOT NULL,
            source TEXT NOT NULL,
            curve_address TEXT,
            curve_slot INTEGER,
            migration_signature TEXT,
            destination_pool TEXT,
            evidence_json TEXT,
            error TEXT
        );
        CREATE TABLE IF NOT EXISTS token_lifecycle_jobs (
            snapshot_id INTEGER PRIMARY KEY,
            mint TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued',
            attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at TEXT,
            last_error TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        
        );
        """
    )
    initialize_pumpportal_schema(connection)
    initialize_mint_authority_schema(connection)
    initialize_kol_wallet_schema(connection)
    callout_columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(automatic_callouts)"
        )
    }
    reset_peak_window_tracking = "peak_window_elapsed" not in callout_columns
    for column, definition in (
        ("peak_window_elapsed", "INTEGER NOT NULL DEFAULT 0"),
        ("peak_message_updated", "INTEGER NOT NULL DEFAULT 0"),
    ):
        if column not in callout_columns:
            connection.execute(
                f"ALTER TABLE automatic_callouts ADD COLUMN {column} {definition}"
            )
    if reset_peak_window_tracking:
        connection.execute(
            """UPDATE automatic_callouts
            SET performance_cursor_snapshot_id=snapshot_id,
                peak_mcap=NULL,peak_mcap_ts=NULL,
                peak_price=NULL,peak_price_ts=NULL,
                peak_window_elapsed=0,peak_message_updated=0"""
        )
    for column, definition in (
        ("outcome_config_json", "TEXT"),
        ("outcome_status", "TEXT NOT NULL DEFAULT 'not_tracked'"),
        ("outcome_return_pct", "REAL"),
        ("outcome_resolved_ts", "TEXT"),
        ("outcome_message_updated", "INTEGER NOT NULL DEFAULT 0"),
    ):
        if column not in callout_columns:
            connection.execute(
                f"ALTER TABLE automatic_callouts ADD COLUMN {column} {definition}"
            )
    _ensure_token_lifecycle_job_columns(connection)


def initialize_candidate_tracking_exclusion_schema(connection):
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS candidate_tracking_exclusions (
            mint TEXT PRIMARY KEY,
            excluded_at TEXT NOT NULL,
            snapshot_id INTEGER NOT NULL,
            failed_criteria_json TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_candidate_tracking_exclusions_time
            ON candidate_tracking_exclusions(excluded_at,mint);
        """
    )






SNAPSHOT_ADDITIONS = {
    "target_token_mint": "TEXT",
    "base_token_mint": "TEXT",
    "base_token_symbol": "TEXT",
    "quote_token_mint": "TEXT",
    "quote_token_symbol": "TEXT",
    "quote_asset": "TEXT",
    "target_token_side": "TEXT",
    "pairing_status": "TEXT",
    "market_cap_usd": "REAL",
    "fdv_usd": "REAL",
    "volume_m5_usd": "REAL",
    "volume_h1_usd": "REAL",
    "volume_h6_usd": "REAL",
    "volume_h24_usd": "REAL",
    "price_change_m5_pct": "REAL",
    "price_change_h1_pct": "REAL",
    "price_change_h6_pct": "REAL",
    "price_change_h24_pct": "REAL",
    "buys_h1": "INTEGER",
    "sells_h1": "INTEGER",
    "buys_h6": "INTEGER",
    "sells_h6": "INTEGER",
    "txns_m5": "INTEGER",
    "txns_h1": "INTEGER",
    "txns_h6": "INTEGER",
    "txns_h24": "INTEGER",
    "liquidity_to_market_cap": "REAL",
    "liquidity_change_m5_pct": "REAL",
    "liquidity_change_h1_pct": "REAL",
    "liquidity_change_h6_pct": "REAL",
    "liquidity_change_h24_pct": "REAL",
    "volume_acceleration_h1_vs_h6": "REAL",
    "volume_acceleration_h6_vs_h24": "REAL",
    "pool_age_minutes": "REAL",
    "token_age_minutes": "REAL",
    "price_return_m5_pct": "REAL",
    "price_return_h1_pct": "REAL",
    "price_return_h6_pct": "REAL",
    "price_return_h24_pct": "REAL",
    "price_volatility_m5_pct": "REAL",
    "price_volatility_h1_pct": "REAL",
    "price_volatility_h6_pct": "REAL",
    "price_volatility_h24_pct": "REAL",
    "max_drawdown_m5_pct": "REAL",
    "max_drawdown_h1_pct": "REAL",
    "max_drawdown_h6_pct": "REAL",
    "max_drawdown_h24_pct": "REAL",
    "volume_acceleration_m5_vs_h1": "REAL",
    "volume_to_market_cap_h24": "REAL",
    "price_volume_divergence_h1": "INTEGER",
    "abnormal_price_jump_m5": "INTEGER",
    "prolonged_flat_minutes": "REAL",
    "gt_buyers_h6": "INTEGER",
    "gt_sellers_h6": "INTEGER",
    "gt_stats_observed_at": "TEXT",
    "market_source": "TEXT",
    "market_source_ts": "TEXT",
    "market_data_status": "TEXT",
    "market_coverage_json": "TEXT",
}


PRO_BUYER_SCHEMA = """
CREATE TABLE IF NOT EXISTS pro_buyer_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mint TEXT NOT NULL,
    qualified_wallet_count INTEGER,
    source TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    status TEXT NOT NULL,
    evidence_json TEXT NOT NULL DEFAULT '{}'
)
"""


def connect(path=DB_PATH):
    path = Path(path)
    if runtime_schema_is_bootstrapped():
        if not path.is_file():
            raise FileNotFoundError(
                f"Bootstrapped Hunter database not found: {path}"
            )
        path_key = str(path.resolve())
        validate = path_key not in _BOOTSTRAPPED_DATABASE_PATHS
        connection = _connect_runtime(path, validate_schema=validate)
        _BOOTSTRAPPED_DATABASE_PATHS.add(path_key)
        return connection

    path_key = str(path.resolve())
    with _BOOTSTRAP_GUARD:
        if path_key in _BOOTSTRAPPED_DATABASE_PATHS:
            return _connect_runtime(path, validate_schema=False)

        path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(path, timeout=60)
        try:
            deadline = time.monotonic() + SCHEMA_LOCK_TIMEOUT_SECONDS
            with _schema_initialization_lock(path):
                while True:
                    try:
                        connection.execute(
                            f"PRAGMA busy_timeout = {SQLITE_BUSY_TIMEOUT_MS}"
                        )
                        _initialize_connection_schema(connection)
                        connection.commit()
                        connection.execute(
                            f"PRAGMA busy_timeout = "
                            f"{SQLITE_RUNTIME_BUSY_TIMEOUT_MS}"
                        )
                        break
                    except sqlite3.OperationalError as error:
                        connection.rollback()
                        if not any(
                            marker in str(error).lower()
                            for marker in (
                                "database is locked",
                                "database is busy",
                            )
                        ):
                            raise
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError(
                                "Timed out initializing Hunter database "
                                f"schema after {SCHEMA_LOCK_TIMEOUT_SECONDS} "
                                "seconds."
                            ) from error
                        time.sleep(min(0.05, remaining))
        except Exception:
            connection.close()
            raise
        _BOOTSTRAPPED_DATABASE_PATHS.add(path_key)
        return connection


def _connect_runtime(path, *, validate_schema):
    if not path.is_file():
        raise FileNotFoundError(
            f"Bootstrapped Hunter database not found: {path}"
        )
    connection = sqlite3.connect(path, timeout=60)
    try:
        connection.execute(
            f"PRAGMA busy_timeout = {SQLITE_RUNTIME_BUSY_TIMEOUT_MS}"
        )
        if validate_schema:
            _validate_runtime_schema(connection)
        return connection
    except Exception:
        connection.close()
        raise


def _initialize_connection_schema(connection):
    connection.execute("PRAGMA journal_mode=WAL")
    connection.executescript(PRO_BUYER_SCHEMA)
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS candidates (
            mint TEXT PRIMARY KEY,
            first_seen_at TEXT,
            symbol TEXT,
            first_dex_id TEXT,
            first_mcap REAL,
            last_pool_seen_at TEXT
        );
        CREATE TABLE IF NOT EXISTS snapshots (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            mint TEXT,
            ts TEXT,
            found INTEGER,
            dex_id TEXT,
            pair_address TEXT,
            mcap REAL,
            liquidity_usd REAL,
            price_usd REAL,
            buys_m5 INTEGER,
            sells_m5 INTEGER,
            buys_h24 INTEGER,
            sells_h24 INTEGER,
            has_social INTEGER,
            pair_created_at_ms INTEGER,
            raw_json TEXT
        );
        CREATE TABLE IF NOT EXISTS heartbeats (
            ts TEXT,
            dex_profile_returned INTEGER,
            dex_profile_new INTEGER,
            dex_profile_overlap INTEGER,
            dex_profile_status TEXT,
            dex_profile_requests INTEGER,
            dex_profile_429_count INTEGER,
            dex_empty_batches INTEGER,
            dex_429_count INTEGER,
            dex_error_count INTEGER,
            snapshot_pass_seconds REAL,
            due_mints INTEGER,
            passes_skipped INTEGER,
            possible_gap INTEGER,
            http_429_count INTEGER
        );
        CREATE TABLE IF NOT EXISTS dexscreener_profile_observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            fetched_at TEXT NOT NULL,
            http_status INTEGER,
            status TEXT NOT NULL,
            returned_count INTEGER NOT NULL DEFAULT 0,
            new_count INTEGER NOT NULL DEFAULT 0,
            overlap_count INTEGER NOT NULL DEFAULT 0,
            response_json TEXT,
            error TEXT
        );
        CREATE TABLE IF NOT EXISTS dexscreener_batch_observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            endpoint TEXT NOT NULL,
            requested_mints_json TEXT NOT NULL,
            fetched_at TEXT NOT NULL,
            http_status INTEGER,
            outcome TEXT NOT NULL,
            response_json TEXT,
            error TEXT
        );
        CREATE TABLE IF NOT EXISTS pools (
            pool_address TEXT PRIMARY KEY,
            mint TEXT,
            first_seen_at TEXT
        );
        CREATE TABLE IF NOT EXISTS token_lifecycle_observations (
            snapshot_id INTEGER PRIMARY KEY,
            mint TEXT NOT NULL,
            launchpad TEXT,
            status TEXT NOT NULL,
            observed_at TEXT NOT NULL,
            source TEXT NOT NULL,
            curve_address TEXT,
            curve_slot INTEGER,
            migration_signature TEXT,
            destination_pool TEXT,
            evidence_json TEXT,
            error TEXT
        );
        CREATE TABLE IF NOT EXISTS token_lifecycle_jobs (
            snapshot_id INTEGER PRIMARY KEY,
            mint TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued',
            attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at TEXT,
            last_error TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """
    )
    initialize_pumpportal_schema(connection)
    initialize_mint_authority_schema(connection)
    initialize_kol_wallet_schema(connection)
    _ensure_token_lifecycle_job_columns(connection)
    snapshot_columns = {
        row[1] for row in connection.execute(        
"PRAGMA table_info(snapshots)")
    }
    for column in (
        "gt_buyers_m5",
        "gt_sellers_m5",
        "gt_buyers_h1",
        "gt_sellers_h1",
        "gt_buyers_h6",
        "gt_sellers_h6",
        "gt_buyers_h24",
        "gt_sellers_h24",
    ):
        if column not in snapshot_columns:
            connection.execute(
                f"ALTER TABLE snapshots ADD COLUMN {column} INTEGER"
            )
            snapshot_columns.add(column)
    for column, column_type in SNAPSHOT_ADDITIONS.items():
        if column not in snapshot_columns:
            connection.execute(
                f"ALTER TABLE snapshots ADD COLUMN {column} {column_type}"
            )
            snapshot_columns.add(column)
    columns = {row[1] for row in connection.execute("PRAGMA table_info(candidates)")}
    if "last_pool_seen_at" not in columns:
        connection.execute("ALTER TABLE candidates ADD COLUMN last_pool_seen_at TEXT")
    missing_pool_times = connection.execute(
        "SELECT 1 FROM candidates WHERE last_pool_seen_at IS NULL LIMIT 1"
    ).fetchone()
    if missing_pool_times is not None:
        connection.execute(
            """UPDATE candidates SET last_pool_seen_at = first_seen_at
            WHERE last_pool_seen_at IS NULL AND first_seen_at IS NOT NULL"""
        )
    heartbeat_columns = {row[1] for row in connection.execute("PRAGMA table_info(heartbeats)")}
    for column, column_type in (
        ("dex_profile_returned", "INTEGER"),
        ("dex_profile_new", "INTEGER"),
        ("dex_profile_overlap", "INTEGER"),
        ("dex_profile_status", "TEXT"),
        ("dex_profile_requests", "INTEGER"),
        ("dex_profile_429_count", "INTEGER"),
    ):
        if column not in heartbeat_columns:
            connection.execute(
                f"ALTER TABLE heartbeats ADD COLUMN {column} {column_type}"
            )
    for column in (
        "possible_gap",
        "http_429_count",
        "dex_empty_batches",
        "dex_429_count",
        "dex_error_count",
    ):
        if column not in heartbeat_columns:
            connection.execute(f"ALTER TABLE heartbeats ADD COLUMN {column} INTEGER")
    for column, column_type in (
        ("snapshot_pass_seconds", "REAL"),
        ("due_mints", "INTEGER"),
        ("passes_skipped", "INTEGER"),
    ):
        if column not in heartbeat_columns:
            connection.execute(
                f"ALTER TABLE heartbeats ADD COLUMN {column} {column_type}"
            )
            heartbeat_columns.add(column)
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS security_observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            snapshot_id INTEGER NOT NULL UNIQUE,
            mint TEXT NOT NULL,
            observed_at TEXT NOT NULL,
            source_timestamp TEXT,
            http_status INTEGER,
            seconds_since_snapshot REAL,
            ds_liquidity_usd REAL,
            ds_mcap REAL,
            score INTEGER,
            score_normalised REAL,
            rugged INTEGER,
            mint_authority_active INTEGER,
            freeze_authority_active INTEGER,
            creator TEXT,
            creator_balance_pct REAL,
            total_holders INTEGER,
            total_market_liquidity REAL,
            total_lp_providers INTEGER,
            graph_insiders INTEGER,
            insider_holders_in_top20 INTEGER,
            pool_held_pct REAL,
            top1_nonpool_pct REAL,
            top5_nonpool_pct REAL,
            top10_nonpool_pct REAL,
            danger_risk_count INTEGER,
            warn_risk_count INTEGER,
            risks_json TEXT,
            creator_tokens_count INTEGER,
            launchpad TEXT,
            top_holders_json TEXT,
            report_json TEXT,
            report_parse_status TEXT,
            report_semantic_status TEXT,
            report_freshness_status TEXT,
            report_validation_json TEXT,
            source_timestamp_field TEXT,
            lp_lock_evidence_json TEXT,
            authority_evidence_json TEXT,
            error_category TEXT,
            error_details TEXT
        );
        CREATE TABLE IF NOT EXISTS collection_status (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            provider TEXT NOT NULL,
            data_type TEXT NOT NULL,
            snapshot_id INTEGER NOT NULL,
            mint TEXT NOT NULL,
            status TEXT NOT NULL,
            provider_observed_at TEXT,
            coverage_start TEXT,
            coverage_end TEXT,
            cursor TEXT,
            pages_collected INTEGER NOT NULL DEFAULT 0,
            records_collected INTEGER NOT NULL DEFAULT 0,
            error TEXT,
            details_json TEXT,
            updated_at TEXT NOT NULL,
            UNIQUE (provider, data_type, snapshot_id)
        );
        CREATE TABLE IF NOT EXISTS social_observations (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            provider TEXT NOT NULL,
            provider_observation_id TEXT,
            mint TEXT NOT NULL,
            observed_at TEXT NOT NULL,
            source_timestamp TEXT,
            mention_count INTEGER,
            unique_authors INTEGER,
            engagement_count INTEGER,
            promotion_activity INTEGER,
            narrative_tags_json TEXT,
            source_links_json TEXT,
            raw_json TEXT,
            UNIQUE (provider, provider_observation_id)
        );
        """
    )
    security_observation_columns = {
        row[1]
        for row in connection.execute(
            "PRAGMA table_info(security_observations)"
        )
    }
    for column in (
        "report_parse_status", "lp_lock_evidence_json",
        "authority_evidence_json", "report_semantic_status",
        "report_freshness_status", "report_validation_json",
        "source_timestamp_field", "error_category", "error_details",
    ):
        if column not in security_observation_columns:
            connection.execute(
                f"ALTER TABLE security_observations ADD COLUMN {column} TEXT"
            )
            security_observation_columns.add(column)
    connection.execute(
        """CREATE TABLE IF NOT EXISTS callout_observation_watch_state (
            mint TEXT PRIMARY KEY,
            decision_ts TEXT,
            last_requested_at TEXT,
            last_successful_observation_ts TEXT,
            next_attempt_at TEXT,
            consecutive_failures INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            coverage_status TEXT NOT NULL DEFAULT 'tracking',
            coverage_reason TEXT,
            updated_at TEXT NOT NULL
        )"""
    )
    watch_columns = {
        row[1]
        for row in connection.execute(
            "PRAGMA table_info(callout_observation_watch_state)"
        )
    }
    for column, column_type in (
        ("decision_ts", "TEXT"),
        ("last_successful_observation_ts", "TEXT"),
        ("next_attempt_at", "TEXT"),
        ("consecutive_failures", "INTEGER NOT NULL DEFAULT 0"),
        ("last_error", "TEXT"),
        ("coverage_status", "TEXT NOT NULL DEFAULT 'tracking'"),
        ("coverage_reason", "TEXT"),
    ):
        if column not in watch_columns:
            connection.execute(
                f"ALTER TABLE callout_observation_watch_state "
                f"ADD COLUMN {column} {column_type}"
            )
    connection.execute(
        """CREATE INDEX IF NOT EXISTS idx_callout_watch_next_attempt
        ON callout_observation_watch_state(
            next_attempt_at,last_successful_observation_ts
        )"""
    )
    connection.execute(
        """INSERT OR IGNORE INTO pools (pool_address, mint, first_seen_at)
        SELECT pair_address, mint, ts FROM snapshots
        WHERE pair_address IS NOT NULL AND pair_address != ''"""
    )
    initialize_candidate_tracking_exclusion_schema(connection)
    initialize_solana_tracker_schema(connection)
    connection.executescript(
        """
        CREATE INDEX IF NOT EXISTS idx_snapshots_mint_ts
            ON snapshots (mint, ts);
        CREATE INDEX IF NOT EXISTS idx_dexscreener_profile_observations_time
            ON dexscreener_profile_observations (fetched_at,id);
        CREATE INDEX IF NOT EXISTS idx_dexscreener_batch_observations_fetched
            ON dexscreener_batch_observations (fetched_at,id);
        CREATE INDEX IF NOT EXISTS idx_token_lifecycle_mint_time
            ON token_lifecycle_observations (mint, observed_at);
        CREATE INDEX IF NOT EXISTS idx_security_observations_mint_time
            ON security_observations (mint, observed_at);
        CREATE INDEX IF NOT EXISTS idx_collection_status_mint
            ON collection_status (mint, provider, data_type, updated_at);
        CREATE INDEX IF NOT EXISTS idx_social_observations_mint_time
            ON social_observations (mint, observed_at);
        """
    )
    connection.commit()
        
        
        
        
