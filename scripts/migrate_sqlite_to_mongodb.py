"""Copy Hunter's three SQLite stores into MongoDB collections.

This is an offline, repeatable data-import step. It does not switch Hunter's
runtime away from SQLite. Run with --apply only after every Hunter process has
stopped and MONGODB_URI points to the intended Atlas cluster.
"""

import argparse
import hashlib
import json
import os
import sqlite3
import sys
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
# When this file is executed as ``python scripts/migrate_sqlite_to_mongodb.py``,
# Python puts ``scripts`` (not the repository root) on sys.path.  Runtime-lock
# helpers live in the top-level ``app`` package, so make the import independent
# of the caller's working directory and invocation style.
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env", override=False)

DEFAULT_DATABASES = (
    ("hunter", ROOT / "data" / "hunter.db"),
    ("social_evidence", Path(os.getenv(
        "SOCIAL_EVIDENCE_DB", str(ROOT / "data" / "social_evidence.db")
    )).expanduser()),
    ("solana_tracker_usage", ROOT / "data" / "solana_tracker_usage.db"),
)
LOCK_SERVICES = ("supervisor", "collector", "discord-bot", "rugcheck")


def _json_safe(value):
    if isinstance(value, bytes):
        return {"__sqlite_blob_base64__": value.hex()}
    raise TypeError(f"Unsupported SQLite value type: {type(value).__name__}")


def _stable_id(table, row, primary_key, rowid=None, duplicate_number=0):
    if len(primary_key) == 1 and row[primary_key[0]] is not None:
        return row[primary_key[0]]
    if primary_key and all(row[name] is not None for name in primary_key):
        identity = [row[name] for name in primary_key]
    elif rowid is not None:
        return int(rowid)
    else:
        identity = sorted(row.items())
    encoded = json.dumps(
        [table, identity, duplicate_number],
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=_json_safe,
    ).encode("utf-8")
    return "sqlite:" + hashlib.sha256(encoded).hexdigest()


def _table_documents(connection, table):
    quoted = '"' + table.replace('"', '""') + '"'
    columns = connection.execute(f"PRAGMA table_info({quoted})").fetchall()
    primary_key = [row[1] for row in sorted(columns, key=lambda row: row[5]) if row[5]]
    names = [row[1] for row in columns]
    has_rowid = True
    try:
        cursor = connection.execute(f"SELECT rowid,* FROM {quoted} ORDER BY rowid")
        first = cursor.fetchone()
    except sqlite3.OperationalError as error:
        if "rowid" not in str(error).lower():
            raise
        has_rowid = False
        cursor = connection.execute(f"SELECT * FROM {quoted}")
        first = cursor.fetchone()

    rows = []
    if first is not None:
        rows.append(first)
        rows.extend(cursor.fetchall())
    seen = {}
    for raw in rows:
        if has_rowid:
            rowid, values = raw[0], raw[1:]
        else:
            rowid, values = None, raw
        document = dict(zip(names, values))
        if "_id" in document:
            document["sqlite_column__id"] = document.pop("_id")
        canonical = json.dumps(
            document, ensure_ascii=False, sort_keys=True,
            separators=(",", ":"), default=_json_safe,
        )
        duplicate_number = seen.get(canonical, 0)
        seen[canonical] = duplicate_number + 1
        document["_id"] = _stable_id(
            table, document, primary_key, rowid, duplicate_number
        )
        yield document


def inspect_sources(databases):
    inventory = []
    for label, path in databases:
        if not path.is_file():
            inventory.append((label, path, []))
            continue
        uri = path.resolve().as_uri() + "?mode=ro"
        connection = sqlite3.connect(uri, uri=True, timeout=10)
        try:
            tables = [row[0] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name"
            )]
            details = []
            for table in tables:
                quoted = '"' + table.replace('"', '""') + '"'
                count = connection.execute(
                    f"SELECT COUNT(*) FROM {quoted}"
                ).fetchone()[0]
                details.append((table, count))
            inventory.append((label, path, details))
        finally:
            connection.close()
    return inventory


def _target_database_name(root_name, source_name):
    suffix = {
        "hunter": "",
        "social_evidence": "_social",
        "solana_tracker_usage": "_solana_tracker_usage",
    }[source_name]
    return root_name + suffix


def import_sources(databases, *, mongo_uri, root_name, batch_size=500):
    try:
        from pymongo import MongoClient, ReplaceOne
        from pymongo.errors import ServerSelectionTimeoutError
    except ImportError as error:
        raise RuntimeError(
            "Install pymongo from requirements.txt before importing."
        ) from error

    client = MongoClient(
        mongo_uri,
        serverSelectionTimeoutMS=10000,
        connectTimeoutMS=10000,
    )
    try:
        client.admin.command("ping")
    except ServerSelectionTimeoutError as error:
        client.close()
        details = str(error).lower()
        if "ssl handshake failed" in details or "tlsv1_alert_internal_error" in details:
            raise RuntimeError(
                "Atlas hosts resolve and TCP/27017 is reachable, but Atlas rejected "
                "the TLS connection. The most common cause is that this machine's "
                "current public IP is missing or inactive in Atlas > Security > "
                "Network Access. Add the current public IP as a /32 entry and wait "
                "until Atlas marks it Active. If it is already Active, check for a "
                "VPN, proxy, firewall, or antivirus doing TLS inspection. No import "
                "data was written."
            ) from error
        if "getaddrinfo failed" in details or "dns" in details:
            raise RuntimeError(
                "Could not resolve the Atlas cluster address. Verify MONGODB_URI "
                "against the connection string shown for this cluster in Atlas. "
                "No import data was written."
            ) from error
        raise RuntimeError(
            "Could not connect to MongoDB Atlas before import. Check Atlas Network "
            "Access, outbound TCP/27017, and the configured cluster URI. No import "
            "data was written."
        ) from error
    counts = {}
    try:
        for label, path in databases:
            if not path.is_file():
                counts[label] = {}
                continue
            database = client[_target_database_name(root_name, label)]
            connection = sqlite3.connect(
                path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30
            )
            try:
                tables = [row[0] for row in connection.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' "
                    "AND name NOT LIKE 'sqlite_%' ORDER BY name"
                )]
                counts[label] = {}
                for table in tables:
                    collection_name = f"sqlite_import__{table}"
                    collection = database[collection_name]
                    # These names are reserved for this import tool. Rebuild
                    # each staging collection so removed SQLite rows from an
                    # earlier import cannot inflate verification counts.
                    collection.delete_many({})
                    operations = []
                    imported = 0
                    for document in _table_documents(connection, table):
                        operations.append(
                            ReplaceOne({"_id": document["_id"]}, document, upsert=True)
                        )
                        if len(operations) >= batch_size:
                            collection.bulk_write(operations, ordered=False)
                            imported += len(operations)
                            operations = []
                    if operations:
                        collection.bulk_write(operations, ordered=False)
                        imported += len(operations)
                    target_count = collection.count_documents({})
                    source_count = connection.execute(
                        'SELECT COUNT(*) FROM "' + table.replace('"', '""') + '"'
                    ).fetchone()[0]
                    if target_count != source_count or imported != source_count:
                        raise RuntimeError(
                            f"Row-count verification failed for {label}.{table}: "
                            f"source={source_count}, imported={imported}, "
                            f"target={target_count}."
                        )
                    counts[label][table] = source_count
            finally:
                connection.close()
    finally:
        client.close()
    return counts


def _acquire_offline_locks():
    from app.runtime_lock import ProcessLock, runtime_lock_path

    locks = []
    try:
        for service in LOCK_SERVICES:
            lock = ProcessLock(runtime_lock_path(ROOT, service))
            lock.acquire()
            locks.append(lock)
    except Exception:
        for lock in reversed(locks):
            lock.close()
        raise
    return locks


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--apply", action="store_true",
        help="Import rows into Atlas. Without this flag, only show SQLite inventory.",
    )
    parser.add_argument("--batch-size", type=int, default=500)
    arguments = parser.parse_args(argv)
    if arguments.batch_size < 1 or arguments.batch_size > 5000:
        parser.error("--batch-size must be between 1 and 5000")
    inventory = inspect_sources(DEFAULT_DATABASES)
    total_rows = 0
    for label, path, tables in inventory:
        print(f"{label}: {path} ({len(tables)} tables)")
        for table, count in tables:
            total_rows += count
            print(f"  {table}: {count}")
    if not arguments.apply:
        print(f"Inventory only; {total_rows} SQLite rows found. No data copied.")
        return 0

    mongo_uri = os.getenv("MONGODB_URI", "").strip()
    if not mongo_uri:
        raise RuntimeError("Set MONGODB_URI in .env before using --apply.")
    root_name = os.getenv("MONGODB_DATABASE_NAME", "hunter").strip()
    if (
        not root_name
        or len(root_name) > 50
        or any(character not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for character in root_name)
    ):
        raise RuntimeError(
            "MONGODB_DATABASE_NAME must be 1-50 letters, digits, underscores, or hyphens."
        )
    locks = _acquire_offline_locks()
    try:
        counts = import_sources(
            DEFAULT_DATABASES,
            mongo_uri=mongo_uri,
            root_name=root_name,
            batch_size=arguments.batch_size,
        )
    finally:
        for lock in reversed(locks):
            lock.close()
    imported_rows = sum(sum(tables.values()) for tables in counts.values())
    print(f"Import and row-count verification complete: {imported_rows} rows.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        print(f"MongoDB import failed: {type(error).__name__}: {error}", file=sys.stderr)
        raise SystemExit(1)
