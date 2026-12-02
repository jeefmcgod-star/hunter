import errno
import hashlib
import json
import logging
import os
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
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
SQLITE_BUSY_TIMEOUT_MS = 5000
SQLITE_RUNTIME_BUSY_TIMEOUT_MS = 1000
SQLITE_CROSS_PROCESS_WRITE_LOCK_TIMEOUT_SECONDS = 15.0
SCHEMA_BOOTSTRAPPED_ENV = "HUNTER_SCHEMA_BOOTSTRAPPED"
_BOOTSTRAPPED_DATABASE_PATHS = set()
_BOOTSTRAP_GUARD = threading.RLock()
_SCHEMA_INITIALIZATION_MUTEX = threading.RLock()
LOGGER = logging.getLogger(__name__)
SQLITE_SLOW_WRITE_SECONDS = 0.25
SQLITE_WRITE_DIAGNOSTICS_ENABLED = (
    os.getenv("HUNTER_SQLITE_WRITE_DIAGNOSTICS", "").strip().lower()
    in {"1", "true", "yes", "on"}
)
_ALWAYS_TRACE_ADVISORY_WRITES = frozenset({
    ("rugcheck", "persist_rugcheck_observation"),
    ("solana_tracker_collection", "reserve_discovery"),
})
_DATABASE_WRITE_LOCKS = {}
_DATABASE_WRITE_LOCKS_GUARD = threading.Lock()
_DATABASE_WRITE_LOCK_STATE = threading.local()
_DATABASE_MANAGED_TRANSACTION_STATE = threading.local()
_DATABASE_COORDINATED_WRITE_STATE = threading.local()

_COORDINATED_SQLITE_ACTIONS = frozenset(
    getattr(sqlite3, name)
    for name in (
        "SQLITE_INSERT",
        "SQLITE_UPDATE",
        "SQLITE_DELETE",
        "SQLITE_CREATE_INDEX",
        "SQLITE_CREATE_TABLE",
        "SQLITE_CREATE_TEMP_INDEX",
        "SQLITE_CREATE_TEMP_TABLE",
        "SQLITE_CREATE_TEMP_TRIGGER",
        "SQLITE_CREATE_TEMP_VIEW",
        "SQLITE_CREATE_TRIGGER",
        "SQLITE_CREATE_VTABLE",
        "SQLITE_CREATE_VIEW",
        "SQLITE_DROP_INDEX",
        "SQLITE_DROP_TABLE",
        "SQLITE_DROP_TEMP_INDEX",
        "SQLITE_DROP_TEMP_TABLE",
        "SQLITE_DROP_TEMP_TRIGGER",
        "SQLITE_DROP_TEMP_VIEW",
        "SQLITE_DROP_TRIGGER",
        "SQLITE_DROP_VTABLE",
        "SQLITE_DROP_VIEW",
        "SQLITE_ALTER_TABLE",
        "SQLITE_REINDEX",
        "SQLITE_ANALYZE",
        "SQLITE_ATTACH",
        "SQLITE_DETACH",
        "SQLITE_TRANSACTION",
        "SQLITE_SAVEPOINT",
    )
    if hasattr(sqlite3, name)
)
_DATABASE_MUTATING_PRAGMAS = frozenset({
    "application_id",
    "journal_mode",
    "locking_mode",
    "synchronous",
    "user_version",
    "wal_checkpoint",
})


def _database_identity(connection):
    """Return a stable, non-sensitive identifier for a SQLite main database."""
    try:
        rows = connection.execute("PRAGMA database_list").fetchall()
    except sqlite3.Error:
        rows = ()
    database_path = next(
        (row[2] for row in rows if len(row) > 2 and row[1] == "main"),
        "",
    )
    if database_path:
        identity = os.path.normcase(str(Path(database_path).resolve()))
    else:
        # Independent in-memory connections are independent databases.
        identity = f":memory:{id(connection)}"
    return identity, hashlib.sha256(identity.encode("utf-8")).hexdigest()[:12]


def is_same_database_file(path, other_path):
    """Return whether two paths resolve to the same existing database file."""
    path = Path(path).expanduser().resolve()
    other_path = Path(other_path).expanduser().resolve()
    if path == other_path:
        return True
    return (
        path.is_file()
        and other_path.is_file()
        and os.path.samefile(path, other_path)
    )


def _database_write_lock(identity):
    with _DATABASE_WRITE_LOCKS_GUARD:
        lock = _DATABASE_WRITE_LOCKS.get(identity)
        if lock is None:
            lock = threading.RLock()
            _DATABASE_WRITE_LOCKS[identity] = lock
        return lock


def _read_write_lock_owner(lock_file):
    try:
        lock_file.seek(1)
        raw = lock_file.read(4096)
        owner = json.loads(raw.decode("utf-8")) if raw else None
        return owner if isinstance(owner, dict) else None
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None


def _lock_metadata_age_ms(owner):
    if not isinstance(owner, dict):
        return None
    started = owner.get("started_at")
    if not isinstance(started, str):
        return None
    try:
        parsed = datetime.fromisoformat(started.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return max(0.0, (datetime.now(timezone.utc) - parsed).total_seconds() * 1000)
    except ValueError:
        return None


@contextmanager
def _cross_process_database_write_lock(
    identity, database_id, component, operation
):
    """Serialize cooperating Hunter writers across processes for one DB."""
    if identity.startswith(":memory:"):
        yield 0.0, None
        return
    held = getattr(_DATABASE_WRITE_LOCK_STATE, "held", None)
    if held is None:
        held = {}
        _DATABASE_WRITE_LOCK_STATE.held = held
    current = held.get(identity)
    if current is not None:
        current["depth"] += 1
        try:
            yield 0.0, current.get("owner")
        finally:
            current["depth"] -= 1
        return

    lock_path = Path(f"{identity}.hunter-write.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    wait_started = time.monotonic()
    deadline = wait_started + SQLITE_CROSS_PROCESS_WRITE_LOCK_TIMEOUT_SECONDS
    owner = None
    with lock_path.open("a+b") as lock_file:
        lock_file.seek(0, os.SEEK_END)
        if lock_file.tell() == 0:
            lock_file.write(b"\0")
            lock_file.flush()
        while True:
            try:
                lock_file.seek(0)
                if os.name == "nt":
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    fcntl.flock(
                        lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB
                    )
                break
            except OSError as error:
                if error.errno not in (
                    errno.EACCES, errno.EAGAIN, errno.EDEADLK,
                ):
                    raise
                owner = _read_write_lock_owner(lock_file)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    wait_ms = (time.monotonic() - wait_started) * 1000
                    LOGGER.error(
                        "hunter_advisory_writer_lock_timeout component=%s operation=%s "
                        "database_id=%s pid=%s thread_id=%s wait_ms=%.3f "
                        "observed_advisory_owner_id=%s "
                        "observed_advisory_owner_pid=%s "
                        "observed_advisory_owner_component=%s "
                        "observed_advisory_owner_operation=%s "
                        "owner_metadata_age_ms=%s "
                        "outcome=failure lock_kind=hunter_file_lock",
                        component, operation, database_id, os.getpid(),
                        threading.get_ident(), wait_ms,
                        owner.get("lock_id") if owner else "unknown",
                        owner.get("pid") if owner else "unknown",
                        owner.get("component") if owner else "unknown",
                        owner.get("operation") if owner else "unknown",
                        (
                            f"{_lock_metadata_age_ms(owner):.3f}"
                            if _lock_metadata_age_ms(owner) is not None
                            else "unknown"
                        ),
                    )
                    timeout = TimeoutError(
                        "Timed out waiting for Hunter application writer lock "
                        f"for {component}.{operation}; last observed advisory "
                        "owner metadata "
                        f"lock_id={owner.get('lock_id', 'unknown') if owner else 'unknown'} "
                        f"pid={owner.get('pid', 'unknown') if owner else 'unknown'} "
                        f"component={owner.get('component', 'unknown') if owner else 'unknown'} "
                        f"operation={owner.get('operation', 'unknown') if owner else 'unknown'}."
                    )
                    timeout.hunter_cross_process_lock_wait_seconds = wait_ms / 1000
                    timeout.hunter_observed_advisory_lock_id = (
                        owner.get("lock_id") if owner else None
                    )
                    raise timeout from error
                time.sleep(min(0.05, remaining))

        acquired_at = datetime.now(timezone.utc).isoformat()
        current_owner = {
            "lock_id": uuid.uuid4().hex,
            "pid": os.getpid(),
            "thread_id": threading.get_ident(),
            "component": str(component)[:100],
            "operation": str(operation)[:120],
            "started_at": acquired_at,
            "started_monotonic": time.monotonic(),
        }
        lock_file.seek(1)
        lock_file.truncate()
        lock_file.write(json.dumps(current_owner, sort_keys=True).encode("utf-8"))
        lock_file.flush()
        held[identity] = {
            "depth": 1, "file": lock_file, "owner": current_owner,
        }
        wait_ms = (time.monotonic() - wait_started) * 1000
        trace_lock = (
            SQLITE_WRITE_DIAGNOSTICS_ENABLED
            or (component, operation) in _ALWAYS_TRACE_ADVISORY_WRITES
        )
        if trace_lock:
            LOGGER.info(
                "hunter_advisory_writer_lock_acquired component=%s "
                "operation=%s database_id=%s lock_id=%s pid=%s "
                "thread_id=%s wait_ms=%.3f lock_kind=hunter_file_lock",
                component, operation, database_id, current_owner["lock_id"],
                os.getpid(), threading.get_ident(), wait_ms,
            )
        if wait_ms >= SQLITE_SLOW_WRITE_SECONDS * 1000:
            LOGGER.warning(
                "hunter_advisory_writer_lock_wait component=%s operation=%s "
                "database_id=%s pid=%s thread_id=%s wait_ms=%.3f "
                "previous_owner_metadata_id=%s "
                "previous_owner_metadata_pid=%s "
                "previous_owner_metadata_component=%s "
                "previous_owner_metadata_operation=%s "
                "outcome=acquired lock_kind=hunter_file_lock",
                component, operation, database_id, os.getpid(),
                threading.get_ident(), wait_ms,
                owner.get("lock_id") if owner else "unknown",
                owner.get("pid") if owner else "unknown",
                owner.get("component") if owner else "unknown",
                owner.get("operation") if owner else "unknown",
            )
        held_started = time.monotonic()
        try:
            # Return this acquisition's metadata so transaction completion can
            # be joined to the matching lock-acquired/released pair. The
            # previous metadata is diagnostic only and may be stale.
            yield wait_ms / 1000, current_owner
        finally:
            held_ms = (time.monotonic() - held_started) * 1000
            held.pop(identity, None)
            release_outcome = "released"
            try:
                # Remove stale metadata while this process still owns the OS
                # lock. A later timeout must not mistake the last owner for
                # the current owner.
                lock_file.seek(1)
                lock_file.truncate()
                lock_file.flush()
            except OSError:
                release_outcome = "metadata_clear_failed"
                LOGGER.exception(
                    "hunter_advisory_writer_lock_metadata_clear_failed "
                    "component=%s operation=%s database_id=%s lock_id=%s "
                    "pid=%s thread_id=%s",
                    component, operation, database_id,
                    current_owner["lock_id"], os.getpid(), threading.get_ident(),
                )
            try:
                lock_file.seek(0)
                if os.name == "nt":
                    msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
            except OSError:
                release_outcome = "release_failed"
                LOGGER.exception(
                    "hunter_advisory_writer_lock_release_failed "
                    "component=%s operation=%s database_id=%s lock_id=%s "
                    "pid=%s thread_id=%s",
                    component, operation, database_id,
                    current_owner["lock_id"], os.getpid(), threading.get_ident(),
                )
                raise
            finally:
                if (
                    held_ms >= SQLITE_SLOW_WRITE_SECONDS * 1000
                    or SQLITE_WRITE_DIAGNOSTICS_ENABLED
                    or trace_lock
                ):
                    LOGGER.info(
                        "hunter_advisory_writer_lock_released component=%s "
                        "operation=%s database_id=%s lock_id=%s pid=%s "
                        "thread_id=%s held_ms=%.3f outcome=%s "
                        "lock_kind=hunter_file_lock",
                        component, operation, database_id,
                        current_owner["lock_id"], os.getpid(),
                        threading.get_ident(),
                        held_ms, release_outcome,
                    )


def is_sqlite_lock_error(error):
    """Return whether an SQLite error is a retryable lock conflict."""
    if not isinstance(error, sqlite3.OperationalError):
        return False
    code = getattr(error, "sqlite_errorcode", None)
    if isinstance(code, int):
        return (code & 0xFF) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
    message = str(error).lower()
    return "database is locked" in message or "database is busy" in message


@contextmanager
def coordinate_database_writes(connection, *, component, operation):
    """Coordinate non-transactional schema work with runtime writers.

    SQLite schema bootstrap uses ``executescript`` and migrations that can
    commit internally, so it cannot be safely wrapped by
    ``run_write_transaction``. This context still holds the same per-database
    Hunter locks for its full duration.
    """
    identity, database_id = _database_identity(connection)
    writer_lock = _database_write_lock(identity)
    wait_started = time.monotonic()
    writer_lock.acquire()
    process_wait = time.monotonic() - wait_started
    cross_lock = _cross_process_database_write_lock(
        identity, database_id, component, operation
    )
    entered = False
    held_started = None
    outcome = "failure"
    error_type = None
    previous_coordinated_depth = _coordinated_write_depth_by_id(id(connection))
    coordinated_depth_set = False
    try:
        cross_wait, _ = cross_lock.__enter__()
        entered = True
        held_started = time.monotonic()
        _set_coordinated_write_depth(
            connection, previous_coordinated_depth + 1
        )
        coordinated_depth_set = True
        if (
            process_wait + cross_wait >= SQLITE_SLOW_WRITE_SECONDS
            or SQLITE_WRITE_DIAGNOSTICS_ENABLED
        ):
            LOGGER.info(
                "sqlite_schema_lock_acquired component=%s operation=%s "
                "database_id=%s pid=%s thread_id=%s "
                "process_lock_wait_ms=%.3f cross_process_lock_wait_ms=%.3f",
                component, operation, database_id, os.getpid(),
                threading.get_ident(), process_wait * 1000, cross_wait * 1000,
            )
        yield
        outcome = "success"
    except BaseException as error:
        error_type = type(error).__name__
        raise
    finally:
        try:
            if coordinated_depth_set:
                _set_coordinated_write_depth(
                    connection, previous_coordinated_depth
                )
            if entered:
                cross_lock.__exit__(None, None, None)
        finally:
            writer_lock.release()
            held_ms = (
                (time.monotonic() - held_started) * 1000
                if held_started is not None else 0.0
            )
            LOGGER.info(
                "sqlite_schema_write_complete component=%s "
                "operation=%s database_id=%s pid=%s thread_id=%s "
                "process_lock_wait_ms=%.3f duration_ms=%.3f "
                "outcome=%s error_type=%s",
                component, operation, database_id, os.getpid(),
                threading.get_ident(), process_wait * 1000, held_ms,
                outcome, error_type or "none",
            )


def _managed_transaction_depth(connection):
    depths = getattr(_DATABASE_MANAGED_TRANSACTION_STATE, "depths", None)
    return depths.get(id(connection), 0) if depths is not None else 0


def _set_managed_transaction_depth(connection, depth):
    depths = getattr(_DATABASE_MANAGED_TRANSACTION_STATE, "depths", None)
    if depths is None:
        depths = {}
        _DATABASE_MANAGED_TRANSACTION_STATE.depths = depths
    connection_id = id(connection)
    if depth:
        depths[connection_id] = depth
    else:
        depths.pop(connection_id, None)


def _write_is_coordinated(connection_id):
    return (
        _managed_transaction_depth_by_id(connection_id)
        or _coordinated_write_depth_by_id(connection_id)
    )


def _managed_transaction_depth_by_id(connection_id):
    depths = getattr(_DATABASE_MANAGED_TRANSACTION_STATE, "depths", None)
    return depths.get(connection_id, 0) if depths is not None else 0


def _coordinated_write_depth_by_id(connection_id):
    depths = getattr(_DATABASE_COORDINATED_WRITE_STATE, "depths", None)
    return depths.get(connection_id, 0) if depths is not None else 0


def _set_coordinated_write_depth(connection, depth):
    depths = getattr(_DATABASE_COORDINATED_WRITE_STATE, "depths", None)
    if depths is None:
        depths = {}
        _DATABASE_COORDINATED_WRITE_STATE.depths = depths
    connection_id = id(connection)
    if depth:
        depths[connection_id] = depth
    else:
        depths.pop(connection_id, None)


def _install_write_guard(connection):
    connection_id = id(connection)

    def authorize(action, first, second, database, trigger):
        if action in _COORDINATED_SQLITE_ACTIONS:
            return (
                sqlite3.SQLITE_OK
                if _write_is_coordinated(connection_id)
                else sqlite3.SQLITE_DENY
            )
        if (
            action == sqlite3.SQLITE_PRAGMA
            and second is not None
            and str(first).lower() in _DATABASE_MUTATING_PRAGMAS
        ):
            return (
                sqlite3.SQLITE_OK
                if _write_is_coordinated(connection_id)
                else sqlite3.SQLITE_DENY
            )
        return sqlite3.SQLITE_OK

    connection.set_authorizer(authorize)
    return connection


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
    if connection.in_transaction and not _managed_transaction_depth(connection):
        raise RuntimeError(
            "run_write_transaction cannot coordinate a transaction that was "
            "started outside run_write_transaction; move all writes into one "
            "managed callback."
        )
    database_identity, database_id = _database_identity(connection)
    writer_lock = _database_write_lock(database_identity)
    started = time.monotonic()
    retry_delay_total = 0.0
    for attempt in range(1, max_attempts + 1):
        nested = connection.in_transaction
        savepoint = f"hunter_write_{threading.get_ident()}_{attempt}"
        process_lock_started = time.monotonic()
        writer_lock.acquire()
        process_lock_wait = time.monotonic() - process_lock_started
        cross_process_lock_wait = 0.0
        advisory_lock_id = None
        cross_process_lock = _cross_process_database_write_lock(
            database_identity, database_id, component, operation
        )
        cross_process_lock_entered = False
        sqlite_begin_wait = 0.0
        begin_started = None
        transaction_started = None
        transaction_seconds = 0.0
        retry_delay = 0.0
        previous_managed_depth = _managed_transaction_depth(connection)
        managed_depth_set = False
        try:
            cross_process_lock_wait, lock_owner = cross_process_lock.__enter__()
            cross_process_lock_entered = True
            if isinstance(lock_owner, dict):
                advisory_lock_id = lock_owner.get("lock_id")
            _set_managed_transaction_depth(
                connection, previous_managed_depth + 1
            )
            managed_depth_set = True
            if nested:
                connection.execute(f"SAVEPOINT {savepoint}")
                transaction_started = time.monotonic()
            else:
                begin_started = time.monotonic()
                connection.execute("BEGIN IMMEDIATE")
                sqlite_begin_wait = time.monotonic() - begin_started
                transaction_started = time.monotonic()
            result = callback()
            if nested:
                connection.execute(f"RELEASE SAVEPOINT {savepoint}")
            else:
                connection.commit()
            transaction_seconds = (
                time.monotonic() - transaction_started
                if transaction_started is not None else 0.0
            )
            outcome = "success"
            diagnostic = (
                SQLITE_WRITE_DIAGNOSTICS_ENABLED
                or (component, operation) in _ALWAYS_TRACE_ADVISORY_WRITES
                or process_lock_wait + cross_process_lock_wait + sqlite_begin_wait
                >= SQLITE_SLOW_WRITE_SECONDS
                or transaction_seconds >= SQLITE_SLOW_WRITE_SECONDS
                or attempt > 1
            )
            if diagnostic or LOGGER.isEnabledFor(logging.DEBUG):
                LOGGER.info(
                    "sqlite_write_complete component=%s operation=%s "
                    "database_id=%s pid=%s thread_id=%s "
                    "advisory_lock_id=%s "
                    "process_lock_wait_ms=%.3f cross_process_lock_wait_ms=%.3f "
                    "sqlite_begin_wait_ms=%.3f "
                    "transaction_execution_ms=%.3f retry_delay_ms=%.3f "
                    "retry_count=%s outcome=%s",
                    component, operation, database_id, os.getpid(),
                    threading.get_ident(), advisory_lock_id,
                    process_lock_wait * 1000,
                    cross_process_lock_wait * 1000,
                    sqlite_begin_wait * 1000, transaction_seconds * 1000,
                    retry_delay_total * 1000, attempt - 1, outcome,
                )
            return result, attempt - 1
        except sqlite3.OperationalError as error:
            if begin_started is not None:
                sqlite_begin_wait = max(
                    sqlite_begin_wait, time.monotonic() - begin_started
                )
            transaction_seconds = (
                time.monotonic() - transaction_started
                if transaction_started is not None else 0.0
            )
            if nested and connection.in_transaction:
                try:
                    connection.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
                    connection.execute(f"RELEASE SAVEPOINT {savepoint}")
                except sqlite3.Error:
                    connection.rollback()
            elif connection.in_transaction:
                connection.rollback()
            if not is_sqlite_lock_error(error) or attempt == max_attempts:
                error.hunter_retry_count = attempt - 1
                LOGGER.error(
                    "sqlite_write_failed component=%s operation=%s "
                    "database_id=%s pid=%s thread_id=%s "
                    "advisory_lock_id=%s error=%s "
                    "process_lock_wait_ms=%.3f cross_process_lock_wait_ms=%.3f "
                    "sqlite_begin_wait_ms=%.3f "
                    "transaction_execution_ms=%.3f retry_delay_ms=%.3f "
                    "retry_count=%s/%s elapsed_seconds=%.3f outcome=failure",
                    component, operation, database_id, os.getpid(),
                    threading.get_ident(), advisory_lock_id, error,
                    process_lock_wait * 1000,
                    cross_process_lock_wait * 1000,
                    sqlite_begin_wait * 1000,
                    transaction_seconds * 1000, retry_delay_total * 1000,
                    attempt - 1, max_attempts - 1,
                    time.monotonic() - started,
                )
                raise
            retry_delay = base_delay * (2 ** (attempt - 1))
            LOGGER.warning(
                "sqlite_write_retry component=%s operation=%s "
                "database_id=%s pid=%s thread_id=%s advisory_lock_id=%s "
                "error=%s "
                "process_lock_wait_ms=%.3f cross_process_lock_wait_ms=%.3f "
                "sqlite_begin_wait_ms=%.3f "
                "transaction_execution_ms=%.3f retry_delay_ms=%.3f "
                "retry_count=%s/%s outcome=retrying",
                component, operation, database_id, os.getpid(),
                threading.get_ident(), advisory_lock_id, error,
                process_lock_wait * 1000,
                cross_process_lock_wait * 1000,
                sqlite_begin_wait * 1000,
                transaction_seconds * 1000, retry_delay * 1000,
                attempt, max_attempts - 1,
            )
        except Exception as error:
            cross_process_lock_wait = max(
                cross_process_lock_wait,
                float(getattr(
                    error, "hunter_cross_process_lock_wait_seconds", 0.0
                )),
            )
            advisory_lock_id = advisory_lock_id or getattr(
                error, "hunter_observed_advisory_lock_id", None
            )
            transaction_seconds = (
                time.monotonic() - transaction_started
                if transaction_started is not None else 0.0
            )
            if nested and connection.in_transaction:
                try:
                    connection.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
                    connection.execute(f"RELEASE SAVEPOINT {savepoint}")
                except sqlite3.Error:
                    connection.rollback()
            elif connection.in_transaction:
                connection.rollback()
            LOGGER.error(
                "sqlite_write_failed component=%s operation=%s "
                "database_id=%s pid=%s thread_id=%s "
                "advisory_lock_id=%s "
                "process_lock_wait_ms=%.3f cross_process_lock_wait_ms=%.3f "
                "sqlite_begin_wait_ms=%.3f "
                "transaction_execution_ms=%.3f retry_delay_ms=%.3f "
                "retry_count=%s outcome=failure error_type=%s",
                component, operation, database_id, os.getpid(),
                threading.get_ident(), advisory_lock_id,
                process_lock_wait * 1000,
                cross_process_lock_wait * 1000,
                sqlite_begin_wait * 1000, transaction_seconds * 1000,
                retry_delay_total * 1000, attempt - 1, type(error).__name__,
            )
            raise
        finally:
            if managed_depth_set:
                _set_managed_transaction_depth(
                    connection, previous_managed_depth
                )
            try:
                if cross_process_lock_entered:
                    cross_process_lock.__exit__(None, None, None)
            finally:
                writer_lock.release()
        time.sleep(retry_delay)
        retry_delay_total += retry_delay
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
        "migration_enrichment_jobs",
        "mint_authority_observations",
        "pumpportal_connection_events",
        "callout_observation_watch_state",
        "tracked_kol_wallets",
        "kol_wallet_trade_observations",
        "kol_wallet_stream_state",
        "solana_tracker_kol_holder_scans",
        "groq_key_rotation_state",
        "groq_key_health",
        "groq_key_quota_state",
        "groq_shared_quota_state",
        "groq_model_quota_state",
        "groq_quota_reservations",
        "groq_model_request_budget",
        "groq_model_rate_limit_state",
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
            next_attempt_at TEXT,
            consecutive_failures INTEGER NOT NULL DEFAULT 0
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
    if "consecutive_failures" not in discovery_columns:
        connection.execute(
            "ALTER TABLE solana_tracker_discovery_state "
            "ADD COLUMN consecutive_failures INTEGER NOT NULL DEFAULT 0"
        )
    initialize_solana_tracker_token_info_schema(connection)


def initialize_solana_tracker_token_info_schema(connection):
    """Create token-info observations and KOL holder-scan state."""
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
            risk_activity_json TEXT,
            token_profile_json TEXT,
            market_stats_status TEXT,
            market_stats_json TEXT,
            market_stats_error TEXT,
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
        CREATE TABLE IF NOT EXISTS solana_tracker_kol_holder_scans (
            mint TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            requested_at TEXT NOT NULL,
            next_attempt_at TEXT NOT NULL,
            observed_at TEXT,
            cursor TEXT,
            pages_fetched INTEGER NOT NULL DEFAULT 0,
            total_holders INTEGER,
            matched_wallets_json TEXT NOT NULL DEFAULT '[]',
            tracked_wallets_json TEXT NOT NULL DEFAULT '[]',
            attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_sol_tracker_kol_holders_due
            ON solana_tracker_kol_holder_scans(status,next_attempt_at,mint);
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
        ("risk_activity_json", "TEXT"),
        ("token_profile_json", "TEXT"),
        ("market_stats_status", "TEXT"),
        ("market_stats_json", "TEXT"),
        ("market_stats_error", "TEXT"),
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
        CREATE TABLE IF NOT EXISTS migration_enrichment_jobs (
            event_id TEXT PRIMARY KEY,
            mint TEXT NOT NULL,
            pool TEXT,
            event_received_at TEXT NOT NULL,
            search_status TEXT NOT NULL DEFAULT 'pending',
            search_attempt_count INTEGER NOT NULL DEFAULT 0,
            search_first_request_at TEXT,
            search_data_received_at TEXT,
            search_next_attempt_at TEXT,
            search_fee_total REAL,
            search_last_error TEXT,
            dex_status TEXT NOT NULL DEFAULT 'pending',
            dex_attempt_count INTEGER NOT NULL DEFAULT 0,
            dex_first_request_at TEXT,
            dex_pair_available_at TEXT,
            dex_next_attempt_at TEXT,
            dex_last_error TEXT,
            fee_status TEXT NOT NULL DEFAULT 'pending',
            fee_attempt_count INTEGER NOT NULL DEFAULT 0,
            fee_first_request_at TEXT,
            fee_data_received_at TEXT,
            fee_next_attempt_at TEXT,
            fee_last_error TEXT,
            holder_status TEXT NOT NULL DEFAULT 'pending',
            holder_attempt_count INTEGER NOT NULL DEFAULT 0,
            holder_first_request_at TEXT,
            holder_data_received_at TEXT,
            holder_next_attempt_at TEXT,
            holder_last_error TEXT,
            eligibility_evaluated_at TEXT,
            eligibility_evaluation_count INTEGER NOT NULL DEFAULT 0,
            callout_delivered_at TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_migration_enrichment_fee_due
            ON migration_enrichment_jobs(fee_status,fee_next_attempt_at,event_received_at);
        CREATE INDEX IF NOT EXISTS idx_migration_enrichment_holder_due
            ON migration_enrichment_jobs(holder_status,holder_next_attempt_at,event_received_at);
        CREATE INDEX IF NOT EXISTS idx_migration_enrichment_dex_due
            ON migration_enrichment_jobs(dex_status,dex_next_attempt_at,event_received_at);
        CREATE INDEX IF NOT EXISTS idx_migration_enrichment_mint
            ON migration_enrichment_jobs(mint,event_received_at);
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
        CREATE TABLE IF NOT EXISTS callout_timing_holds (
            mint TEXT PRIMARY KEY,
            first_deferred_at TEXT NOT NULL,
            last_deferred_at TEXT NOT NULL,
            next_observation_at TEXT NOT NULL,
            reason TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS groq_key_rotation_state (
            purpose TEXT PRIMARY KEY,
            next_key_index INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS groq_key_health (
            key_id TEXT PRIMARY KEY,
            organization_id TEXT,
            cooldown_until TEXT,
            failure_count INTEGER NOT NULL DEFAULT 0,
            last_status INTEGER,
            last_error_type TEXT,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS groq_key_quota_state (
            key_id TEXT PRIMARY KEY,
            cooldown_until TEXT,
            remaining_tokens INTEGER,
            remaining_requests INTEGER,
            token_reset_seconds REAL,
            request_reset_seconds REAL,
            last_status INTEGER,
            last_error_type TEXT,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS groq_shared_quota_state (
            quota_scope TEXT PRIMARY KEY,
            cooldown_until TEXT,
            remaining_tokens INTEGER,
            remaining_requests INTEGER,
            token_reset_seconds REAL,
            request_reset_seconds REAL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS groq_model_quota_state (
            key_id TEXT NOT NULL,
            model TEXT NOT NULL,
            cooldown_until TEXT,
            remaining_tokens INTEGER,
            remaining_requests INTEGER,
            limit_tokens INTEGER,
            limit_requests INTEGER,
            last_prompt_tokens INTEGER,
            last_completion_tokens INTEGER,
            token_reset_seconds REAL,
            request_reset_seconds REAL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY(key_id,model)
        );
        CREATE TABLE IF NOT EXISTS groq_quota_reservations (
            reservation_id TEXT PRIMARY KEY,
            key_id TEXT NOT NULL,
            model TEXT NOT NULL,
            reserved_tokens INTEGER NOT NULL,
            expires_at TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_groq_quota_reservations_capacity
            ON groq_quota_reservations(key_id,model,expires_at);
        CREATE TABLE IF NOT EXISTS groq_model_request_budget (
            request_id TEXT PRIMARY KEY,
            key_id TEXT,
            organization_id TEXT,
            model TEXT NOT NULL,
            reserved_tokens INTEGER NOT NULL,
            actual_tokens INTEGER,
            request_status TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_groq_model_request_budget_window
            ON groq_model_request_budget(key_id,model,created_at);
        CREATE TABLE IF NOT EXISTS groq_model_rate_limit_state (
            model TEXT PRIMARY KEY,
            cooldown_until TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS callout_thesis_jobs (
            callout_id INTEGER PRIMARY KEY,
            status TEXT NOT NULL DEFAULT 'queued',
            attempts INTEGER NOT NULL DEFAULT 0,
            recovery_count INTEGER NOT NULL DEFAULT 0,
            next_attempt_at TEXT,
            lease_until TEXT,
            result_json TEXT,
            last_error TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (callout_id) REFERENCES automatic_callouts(id)
        );
        CREATE INDEX IF NOT EXISTS idx_callout_thesis_jobs_due
            ON callout_thesis_jobs(status,next_attempt_at,callout_id);
        CREATE TABLE IF NOT EXISTS test_only_callout_thesis_jobs (
            callout_id INTEGER PRIMARY KEY,
            status TEXT NOT NULL DEFAULT 'queued',
            attempts INTEGER NOT NULL DEFAULT 0,
            recovery_count INTEGER NOT NULL DEFAULT 0,
            next_attempt_at TEXT,
            lease_until TEXT,
            result_json TEXT,
            last_error TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (callout_id) REFERENCES test_only_callouts(id)
        );
        CREATE INDEX IF NOT EXISTS idx_test_only_callout_thesis_jobs_due
            ON test_only_callout_thesis_jobs(status,next_attempt_at,callout_id);
        CREATE INDEX IF NOT EXISTS idx_callout_timing_holds_due
            ON callout_timing_holds(next_observation_at);
        CREATE TABLE IF NOT EXISTS pumpportal_connection_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_type TEXT NOT NULL,
            occurred_at TEXT NOT NULL,
            error_type TEXT,
            error_text TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_pumpportal_connection_events_time
            ON pumpportal_connection_events(occurred_at,id);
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
    enrichment_columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(migration_enrichment_jobs)"
        )
    }
    for column, definition in (
        ("market_provider", "TEXT"),
        ("market_pool_id", "TEXT"),
        ("search_status", "TEXT NOT NULL DEFAULT 'pending'"),
        ("search_attempt_count", "INTEGER NOT NULL DEFAULT 0"),
        ("search_first_request_at", "TEXT"),
        ("search_data_received_at", "TEXT"),
        ("search_next_attempt_at", "TEXT"),
        ("search_fee_total", "REAL"),
        ("search_last_error", "TEXT"),
    ):
        if column not in enrichment_columns:
            connection.execute(
                "ALTER TABLE migration_enrichment_jobs "
                f"ADD COLUMN {column} {definition}"
            )
    connection.execute(
        """CREATE INDEX IF NOT EXISTS idx_migration_enrichment_search_due
        ON migration_enrichment_jobs(
            search_status,search_next_attempt_at,event_received_at
        )"""
    )
    connection.execute(
        """UPDATE migration_enrichment_jobs
        SET dex_status='pending',dex_next_attempt_at=NULL,
            dex_last_error=NULL
        WHERE dex_status='failed' AND dex_last_error IN (
            'Solana Tracker token response did not contain the exact migration pool.',
            'Solana Tracker has not returned the exact migration pool.',
            'Solana Tracker response did not normalize to the exact migration pool.'
        )"""
    )
    connection.execute(
        """UPDATE migration_enrichment_jobs
        SET holder_status='pending',holder_next_attempt_at=NULL,
            holder_last_error=NULL
        WHERE holder_status='failed'"""
    )
    connection.execute(
        """UPDATE migration_enrichment_jobs
        SET fee_status='pending',fee_next_attempt_at=NULL,fee_last_error=NULL
        WHERE fee_status='failed'"""
    )
    connection.execute(
        """UPDATE migration_enrichment_jobs
        SET dex_status='pending',dex_next_attempt_at=NULL,dex_last_error=NULL
        WHERE dex_status='failed'"""
    )
    connection.execute(
        """UPDATE migration_enrichment_jobs
        SET search_status='rejected',
            search_next_attempt_at=NULL,
            search_last_error=COALESCE(
                search_last_error,'RugCheck hard rejection recorded previously.'
            )
        WHERE search_status='pending'
          AND holder_data_received_at IS NOT NULL
          AND (
              fee_status='skipped_rugcheck_rejected'
              OR dex_status='skipped_rugcheck_rejected'
          )"""
    )
    # An earlier eligibility rule rejected migrations whose fee total was
    # above 2.7 SOL. That ceiling was removed; reopen only those legacy rows
    # so the current minimum-only rule can evaluate them.
    connection.execute(
        """UPDATE migration_enrichment_jobs
        SET search_status='pending',search_fee_total=NULL,
            search_data_received_at=NULL,search_next_attempt_at=NULL,
            search_last_error=NULL,
            search_attempt_count=0,search_first_request_at=NULL,
            fee_status='pending',fee_next_attempt_at=NULL,fee_last_error=NULL,
            dex_status='pending',dex_next_attempt_at=NULL,dex_last_error=NULL,
            updated_at=datetime('now')
        WHERE search_status='rejected'
          AND search_last_error='total_fees_paid_above_2_7_sol'"""
    )
    connection.execute(
        """UPDATE pumpportal_migration_event_inbox
        SET processing_status='pending',processed_at=NULL,
            processing_error='waiting_for_market_snapshot',
            next_discovery_at=NULL,last_discovery_error=NULL
        WHERE processing_status='rejected_eligibility'
          AND processing_error LIKE '%total_fees_paid_above_2_7_sol%'
          AND event_id IN (
              SELECT event_id FROM migration_enrichment_jobs
              WHERE search_status='pending'
                AND search_last_error IS NULL
          )"""
    )
    connection.execute(
        """UPDATE pumpportal_migration_event_inbox
        SET processing_status='rejected_rugcheck',
            processed_at=COALESCE(processed_at,received_at),
            processing_error=COALESCE(
                processing_error,'RugCheck hard rejection recorded previously.'
            ),
            next_discovery_at=NULL,last_discovery_error=NULL
        WHERE processing_status IN ('pending','associated')
          AND event_id IN (
              SELECT event_id FROM migration_enrichment_jobs
              WHERE search_status='rejected'
                AND (
                    fee_status='skipped_rugcheck_rejected'
                    OR dex_status='skipped_rugcheck_rejected'
                )
          )"""
    )
    connection.execute(
        """INSERT OR IGNORE INTO migration_enrichment_jobs
        (event_id,mint,pool,event_received_at,created_at,updated_at)
        SELECT event_id,mint,pool,received_at,received_at,received_at
        FROM pumpportal_migration_event_inbox
        WHERE mint IS NOT NULL
          AND processing_status NOT LIKE 'rejected%'
          AND processing_status<>'coalesced_duplicate'"""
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
            discord_sent_at TEXT,
            thesis_message_updated INTEGER NOT NULL DEFAULT 0,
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
            peak_update_stage INTEGER NOT NULL DEFAULT 0,
            peak_checkpoint_json TEXT,
            outcome_config_json TEXT,
            outcome_status TEXT NOT NULL DEFAULT 'not_tracked',
            outcome_return_pct REAL,
            outcome_resolved_ts TEXT,
            outcome_message_updated INTEGER NOT NULL DEFAULT 0,
            access_mention_status TEXT NOT NULL DEFAULT 'sent',
            access_mention_error TEXT,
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
        CREATE TABLE IF NOT EXISTS test_only_callout_eligibility_decisions (
            snapshot_id INTEGER PRIMARY KEY,
            mint TEXT NOT NULL,
            stage TEXT NOT NULL,
            decision_status TEXT NOT NULL,
            checks_json TEXT NOT NULL,
            evaluated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS test_only_callouts (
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
            narrative_status TEXT NOT NULL DEFAULT 'not_applicable',
            delivery_status TEXT NOT NULL DEFAULT 'queued',
            discord_channel_id TEXT,
            discord_message_id TEXT,
            discord_sent_at TEXT,
            thesis_message_updated INTEGER NOT NULL DEFAULT 0,
            access_mention_status TEXT NOT NULL DEFAULT 'sent',
            access_mention_error TEXT,
            delivery_attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at TEXT,
            last_error TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            UNIQUE (mint, stage),
            UNIQUE (snapshot_id)
        );
        CREATE INDEX IF NOT EXISTS idx_automatic_callouts_delivery
            ON automatic_callouts (delivery_status, next_attempt_at, id);
        CREATE INDEX IF NOT EXISTS idx_automatic_callouts_time
            ON automatic_callouts (callout_ts DESC);
        CREATE INDEX IF NOT EXISTS idx_test_only_callouts_delivery
            ON test_only_callouts (delivery_status, next_attempt_at, id);
        CREATE TABLE IF NOT EXISTS callout_price_change_jobs (
            snapshot_id INTEGER PRIMARY KEY,
            mint TEXT NOT NULL,
            pair_address TEXT NOT NULL,
            created_at TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            next_attempt_at TEXT,
            last_error TEXT,
            status TEXT NOT NULL DEFAULT 'queued',
            m5_pct REAL,
            h1_pct REAL,
            observed_at TEXT,
            pair_created_at_ms INTEGER
        );
        CREATE INDEX IF NOT EXISTS idx_callout_price_change_jobs_due
            ON callout_price_change_jobs(status,next_attempt_at,snapshot_id);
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
        CREATE TABLE IF NOT EXISTS callout_timing_holds (
            mint TEXT PRIMARY KEY,
            first_deferred_at TEXT NOT NULL,
            last_deferred_at TEXT NOT NULL,
            next_observation_at TEXT NOT NULL,
            reason TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_callout_timing_holds_due
            ON callout_timing_holds(next_observation_at);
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
    thesis_job_columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(callout_thesis_jobs)"
        )
    }
    if "recovery_count" not in thesis_job_columns:
        connection.execute(
            "ALTER TABLE callout_thesis_jobs ADD COLUMN "
            "recovery_count INTEGER NOT NULL DEFAULT 0"
        )
    test_only_thesis_job_columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(test_only_callout_thesis_jobs)"
        )
    }
    if "recovery_count" not in test_only_thesis_job_columns:
        connection.execute(
            "ALTER TABLE test_only_callout_thesis_jobs ADD COLUMN "
            "recovery_count INTEGER NOT NULL DEFAULT 0"
        )
    initialize_mint_authority_schema(connection)
    initialize_kol_wallet_schema(connection)
    callout_columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(automatic_callouts)"
        )
    }
    add_access_mention_state = "access_mention_status" not in callout_columns
    reset_peak_window_tracking = "peak_window_elapsed" not in callout_columns
    for column, definition in (
        ("discord_sent_at", "TEXT"),
        ("peak_window_elapsed", "INTEGER NOT NULL DEFAULT 0"),
        ("peak_message_updated", "INTEGER NOT NULL DEFAULT 0"),
        ("peak_update_stage", "INTEGER NOT NULL DEFAULT 0"),
        ("peak_checkpoint_json", "TEXT"),
    ):
        if column not in callout_columns:
            connection.execute(
                f"ALTER TABLE automatic_callouts ADD COLUMN {column} {definition}"
            )
    test_only_callout_columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(test_only_callouts)"
        )
    }
    add_test_only_access_mention_state = (
        "access_mention_status" not in test_only_callout_columns
    )
    if "thesis_message_updated" not in test_only_callout_columns:
        connection.execute(
            "ALTER TABLE test_only_callouts ADD COLUMN "
            "thesis_message_updated INTEGER NOT NULL DEFAULT 0"
        )
    for column, definition in (
        ("access_mention_status", "TEXT NOT NULL DEFAULT 'sent'"),
        ("access_mention_error", "TEXT"),
    ):
        if column not in test_only_callout_columns:
            connection.execute(
                f"ALTER TABLE test_only_callouts ADD COLUMN {column} {definition}"
            )
    if add_test_only_access_mention_state:
        connection.execute(
            """UPDATE test_only_callouts SET access_mention_status='pending'
            WHERE delivery_status IN ('queued','sending')"""
        )
    if "peak_update_stage" not in callout_columns:
        connection.execute(
            """UPDATE automatic_callouts
            SET peak_update_stage=4 WHERE peak_message_updated<>0"""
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
        ("access_mention_status", "TEXT NOT NULL DEFAULT 'sent'"),
        ("access_mention_error", "TEXT"),
        ("thesis_message_updated", "INTEGER NOT NULL DEFAULT 0"),
        ("price_change_message_updated", "INTEGER NOT NULL DEFAULT 0"),
    ):
        if column not in callout_columns:
            connection.execute(
                f"ALTER TABLE automatic_callouts ADD COLUMN {column} {definition}"
            )
    if add_access_mention_state:
        connection.execute(
            """UPDATE automatic_callouts SET access_mention_status='pending'
            WHERE delivery_status IN ('queued','sending')"""
        )
    _ensure_token_lifecycle_job_columns(connection)
    quota_columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(groq_model_quota_state)"
        )
    }
    for column in (
        "limit_tokens", "limit_requests",
        "last_prompt_tokens", "last_completion_tokens",
    ):
        if column not in quota_columns:
            connection.execute(
                f"ALTER TABLE groq_model_quota_state ADD COLUMN {column} INTEGER"
            )


def initialize_candidate_tracking_exclusion_schema(connection):
    connection.executescript(
        """
        CREATE TABLE IF NOT EXISTS candidate_tracking_exclusions (
            mint TEXT PRIMARY KEY,
            excluded_at TEXT NOT NULL,
            snapshot_id INTEGER NOT NULL,
            failed_criteria_json TEXT NOT NULL,
            exclusion_type TEXT NOT NULL DEFAULT 'permanent'
        );
        CREATE INDEX IF NOT EXISTS idx_candidate_tracking_exclusions_time
            ON candidate_tracking_exclusions(excluded_at,mint);
        """
    )
    columns = {
        row[1]
        for row in connection.execute(
            "PRAGMA table_info(candidate_tracking_exclusions)"
        )
    }
    if "exclusion_type" not in columns:
        connection.execute(
            "ALTER TABLE candidate_tracking_exclusions "
            "ADD COLUMN exclusion_type TEXT NOT NULL DEFAULT 'permanent'"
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
    "volume_h4_usd": "REAL",
    "volume_h6_usd": "REAL",
    "volume_h24_usd": "REAL",
    "price_change_m5_pct": "REAL",
    "price_change_h1_pct": "REAL",
    "price_change_h4_pct": "REAL",
    "price_change_h6_pct": "REAL",
    "price_change_h24_pct": "REAL",
    "buys_h1": "INTEGER",
    "sells_h1": "INTEGER",
    "buys_h4": "INTEGER",
    "sells_h4": "INTEGER",
    "buys_h6": "INTEGER",
    "sells_h6": "INTEGER",
    "txns_m5": "INTEGER",
    "txns_h1": "INTEGER",
    "txns_h4": "INTEGER",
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
    "price_return_m1_pct": "REAL",
    "price_return_m5_pct": "REAL",
    "price_return_h1_pct": "REAL",
    "price_return_h6_pct": "REAL",
    "price_return_h24_pct": "REAL",
    "price_volatility_m1_pct": "REAL",
    "price_volatility_m5_pct": "REAL",
    "price_volatility_h1_pct": "REAL",
    "price_volatility_h6_pct": "REAL",
    "price_volatility_h24_pct": "REAL",
    "max_drawdown_m1_pct": "REAL",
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
        connection = _install_write_guard(
            sqlite3.connect(path, timeout=60)
        )
        try:
            deadline = time.monotonic() + SCHEMA_LOCK_TIMEOUT_SECONDS
            with _schema_initialization_lock(path):
                while True:
                    try:
                        with coordinate_database_writes(
                            connection,
                            component="database_schema",
                            operation="initialize_connection_schema",
                        ):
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
    connection = _install_write_guard(
        sqlite3.connect(path, timeout=60)
    )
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


def connect_runtime(path=DB_PATH, *, validate_schema=True):
    """Open an existing Hunter database with coordinated-write enforcement."""
    return _connect_runtime(Path(path), validate_schema=validate_schema)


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
        CREATE INDEX IF NOT EXISTS idx_candidates_first_seen_at
            ON candidates (first_seen_at, mint);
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
        ("scheduled_migrations", "INTEGER"),
        ("scheduled_callout_watches", "INTEGER"),
        ("skipped_callout_watches_capacity", "INTEGER"),
        ("scheduled_priority_candidates", "INTEGER"),
        ("scheduled_regular_candidates", "INTEGER"),
        ("skipped_migrations_capacity", "INTEGER"),
        ("skipped_priority_capacity", "INTEGER"),
        ("skipped_regular_capacity", "INTEGER"),
        ("dormant_below_market_cap", "INTEGER"),
        ("snapshots_pruned", "INTEGER"),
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
    # Do not backfill the entire snapshots table at connection bootstrap.
    # On established databases this rescans gigabytes while holding the
    # application-wide writer lock. Historical pool lookups can fall back to
    # snapshots; new pool associations are written with each new snapshot.
    initialize_candidate_tracking_exclusion_schema(connection)
    initialize_solana_tracker_schema(connection)
    connection.executescript(
        """
        CREATE INDEX IF NOT EXISTS idx_snapshots_mint_ts
            ON snapshots (mint, ts);
        CREATE INDEX IF NOT EXISTS idx_snapshots_mint_found_id
            ON snapshots (mint, found, id DESC);
        CREATE INDEX IF NOT EXISTS idx_snapshots_mint_pair_history
            ON snapshots (
                mint, pair_address, ts DESC, id DESC,
                price_usd, liquidity_usd, volume_h1_usd
            ) WHERE found = 1;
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
        CREATE TABLE IF NOT EXISTS ml_candidate_evaluations (
            snapshot_id INTEGER PRIMARY KEY,
            mint TEXT NOT NULL,
            decision_ts TEXT NOT NULL,
            stage TEXT NOT NULL,
            feature_schema_version TEXT NOT NULL,
            features_json TEXT NOT NULL,
            capture_source TEXT NOT NULL,
            eligibility_status TEXT NOT NULL,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_ml_evaluations_mint_time
            ON ml_candidate_evaluations (mint, decision_ts);
        CREATE TABLE IF NOT EXISTS ml_candidate_outcomes (
            snapshot_id INTEGER NOT NULL,
            horizon_minutes INTEGER NOT NULL,
            outcome_status TEXT NOT NULL,
            outcome_basis TEXT NOT NULL,
            entry_market_cap REAL,
            entry_market_cap_with_slippage REAL,
            observed_peak_value REAL,
            observed_trough_value REAL,
            max_upside_pct REAL,
            max_drawdown_pct REAL,
            outcome_start_ts TEXT,
            outcome_end_ts TEXT,
            observed_end_ts TEXT,
            coverage_json TEXT NOT NULL DEFAULT '{}',
            updated_at TEXT NOT NULL,
            PRIMARY KEY (snapshot_id,horizon_minutes)
        );
        CREATE INDEX IF NOT EXISTS idx_ml_outcomes_status_horizon
            ON ml_candidate_outcomes (outcome_status,horizon_minutes,outcome_end_ts);
        CREATE TABLE IF NOT EXISTS ml_model_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            target TEXT NOT NULL,
            status TEXT NOT NULL,
            mode TEXT NOT NULL,
            algorithm TEXT NOT NULL,
            train_samples INTEGER NOT NULL,
            test_samples INTEGER NOT NULL,
            training_start_ts TEXT,
            training_end_ts TEXT,
            validation_start_ts TEXT,
            validation_end_ts TEXT,
            data_cutoff_ts TEXT,
            metrics_json TEXT NOT NULL DEFAULT '{}',
            model_json TEXT,
            created_at TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS idx_ml_model_runs_active
            ON ml_model_runs (target,status,data_cutoff_ts,created_at);
        CREATE TABLE IF NOT EXISTS ml_shadow_predictions (
            snapshot_id INTEGER NOT NULL,
            model_run_id INTEGER NOT NULL,
            target TEXT NOT NULL,
            decision_ts TEXT NOT NULL,
            predicted_pct REAL NOT NULL,
            mode TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (snapshot_id,target)
        );
        CREATE TABLE IF NOT EXISTS ml_pipeline_state (
            id INTEGER PRIMARY KEY CHECK (id=1),
            last_snapshot_id INTEGER NOT NULL DEFAULT 0,
            last_retrained_at TEXT,
            last_trained_outcome_count INTEGER NOT NULL DEFAULT 0,
            updated_at TEXT NOT NULL,
            last_training_attempt_count INTEGER NOT NULL DEFAULT 0,
            last_training_status TEXT
        );
        """
    )
    connection.commit()
        
        
        
        
