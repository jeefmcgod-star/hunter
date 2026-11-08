"""Shared MongoDB runtime connection and collection helpers.

This module is the connection boundary for the staged SQLite-to-MongoDB
runtime migration. Application modules should request collections here rather
than constructing clients independently. Existing Hunter code still uses
SQLite until each persistence workflow has been migrated.
"""

from __future__ import annotations

import os
import threading

from pymongo import MongoClient


_CLIENT = None
_CLIENT_LOCK = threading.Lock()


def _configuration():
    uri = os.getenv("MONGODB_URI", "").strip()
    database_name = os.getenv("MONGODB_DATABASE_NAME", "hunter").strip()
    if not uri:
        raise RuntimeError("MONGODB_URI must be configured for MongoDB runtime access.")
    if not database_name or len(database_name) > 50:
        raise RuntimeError(
            "MONGODB_DATABASE_NAME must contain between 1 and 50 characters."
        )
    if any(character not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for character in database_name):
        raise RuntimeError(
            "MONGODB_DATABASE_NAME may contain only letters, digits, underscores, and hyphens."
        )
    return uri, database_name


def client():
    """Return the process-wide MongoClient, creating it lazily."""
    global _CLIENT
    if _CLIENT is None:
        with _CLIENT_LOCK:
            if _CLIENT is None:
                uri, _ = _configuration()
                _CLIENT = MongoClient(
                    uri,
                    serverSelectionTimeoutMS=10000,
                    connectTimeoutMS=10000,
                    appname="Hunter",
                )
    return _CLIENT


def database():
    """Return Hunter's configured MongoDB database."""
    _, database_name = _configuration()
    return client()[database_name]


def collection(name):
    """Return a named collection from Hunter's configured database."""
    if not name or name.startswith("sqlite_import__"):
        raise ValueError("A runtime collection name is required.")
    return database()[name]


def ping():
    """Verify credentials, network access, and MongoDB availability."""
    client().admin.command("ping")


def close():
    """Close the process-wide client, primarily for orderly shutdown/tests."""
    global _CLIENT
    with _CLIENT_LOCK:
        if _CLIENT is not None:
            _CLIENT.close()
            _CLIENT = None
