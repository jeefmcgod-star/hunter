import json
import hashlib
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from app.db import DB_PATH, is_same_database_file


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_SOCIAL_DB_PATH = ROOT / "data" / "social_evidence.db"
SOCIAL_DB_PATH = Path(
    os.getenv("SOCIAL_EVIDENCE_DB", str(DEFAULT_SOCIAL_DB_PATH))
).expanduser()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def _normalize_timestamp(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(timezone.utc).isoformat()


def connect_social_store(
    path=None, *, read_only=False, timeout=30, hunter_database_path=None
):
    if path is None:
        path = os.getenv("SOCIAL_EVIDENCE_DB", str(DEFAULT_SOCIAL_DB_PATH))
    path = Path(path).expanduser()
    hunter_database_path = hunter_database_path or DB_PATH
    if not read_only and is_same_database_file(path, hunter_database_path):
        raise ValueError(
            "The social evidence store must use a separate file from the "
            "Hunter database."
        )
    if read_only:
        if not path.is_file():
            return None
        connection = sqlite3.connect(
            f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=timeout
        )
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(path, timeout=timeout)
        initialize_social_store(connection)
    connection.row_factory = sqlite3.Row
    connection.execute(f"PRAGMA busy_timeout = {int(timeout * 1000)}")
    return connection


def initialize_social_store(connection):
    connection.executescript(
        """
        PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS social_posts (
            post_id TEXT PRIMARY KEY,
            provider TEXT NOT NULL,
            text TEXT NOT NULL,
            author_id TEXT,
            username TEXT,
            published_at TEXT,
            permalink TEXT,
            profile_json TEXT NOT NULL DEFAULT '{}',
            metrics_json TEXT NOT NULL DEFAULT '{}',
            entities_json TEXT NOT NULL DEFAULT '{}',
            content_hash TEXT NOT NULL DEFAULT '',
            query_key TEXT NOT NULL,
            ingested_at TEXT NOT NULL,
            raw_json TEXT NOT NULL,
            processing_status TEXT NOT NULL DEFAULT 'pending'
        );
        CREATE INDEX IF NOT EXISTS idx_social_posts_author_time
            ON social_posts (author_id, published_at);
        CREATE INDEX IF NOT EXISTS idx_social_posts_published
            ON social_posts (published_at);
        CREATE TABLE IF NOT EXISTS social_authors (
            author_id TEXT PRIMARY KEY,
            username TEXT,
            profile_json TEXT NOT NULL,
            first_seen_at TEXT NOT NULL,
            last_seen_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS social_post_queries (
            post_id TEXT NOT NULL REFERENCES social_posts(post_id),
            query_key TEXT NOT NULL,
            first_seen_at TEXT NOT NULL,
            PRIMARY KEY (post_id,query_key)
        );
        CREATE INDEX IF NOT EXISTS idx_social_post_queries_query
            ON social_post_queries (query_key,post_id);
        CREATE TABLE IF NOT EXISTS social_post_analyses (
            post_id TEXT PRIMARY KEY REFERENCES social_posts(post_id),
            content_hash TEXT NOT NULL,
            model TEXT NOT NULL,
            analysis_json TEXT NOT NULL,
            analyzed_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS social_narratives (
            narrative_key TEXT PRIMARY KEY,
            label TEXT NOT NULL,
            category TEXT NOT NULL,
            summary TEXT NOT NULL,
            interpretation_json TEXT NOT NULL,
            first_seen_at TEXT NOT NULL,
            last_seen_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS social_post_narratives (
            post_id TEXT NOT NULL REFERENCES social_posts(post_id),
            narrative_key TEXT NOT NULL REFERENCES social_narratives(narrative_key),
            relevance REAL,
            relation TEXT,
            PRIMARY KEY (post_id, narrative_key)
        );
        CREATE TABLE IF NOT EXISTS social_catalysts (
            catalyst_key TEXT PRIMARY KEY,
            narrative_key TEXT,
            token_or_project TEXT,
            description TEXT NOT NULL,
            expected_event_at TEXT,
            status TEXT NOT NULL CHECK (
                status IN (
                    'unknown', 'unverified', 'confirmed', 'completed',
                    'cancelled', 'contradicted'
                )
            ),
            source_quality TEXT NOT NULL,
            verification_evidence_json TEXT NOT NULL,
            evidence_post_ids_json TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS social_catalyst_status_history (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            catalyst_key TEXT NOT NULL,
            prior_status TEXT,
            new_status TEXT NOT NULL,
            verification_evidence_json TEXT NOT NULL,
            changed_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS social_fetch_checkpoints (
            query_key TEXT PRIMARY KEY,
            query_hash TEXT,
            since_id TEXT,
            next_token TEXT,
            last_published_at TEXT,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS social_fetch_coverage (
            query_key TEXT PRIMARY KEY,
            provider TEXT NOT NULL,
            attempted_at TEXT NOT NULL,
            status TEXT NOT NULL CHECK (
                status IN ('complete', 'partial', 'failed')
            ),
            pages INTEGER NOT NULL DEFAULT 0,
            new_posts INTEGER NOT NULL DEFAULT 0,
            next_page_pending INTEGER NOT NULL DEFAULT 0,
            details_json TEXT NOT NULL DEFAULT '{}'
        );
        CREATE TABLE IF NOT EXISTS social_analysis_batches (
            batch_hash TEXT PRIMARY KEY,
            model TEXT NOT NULL,
            result_json TEXT NOT NULL,
            analyzed_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS social_token_theses (
            mint TEXT NOT NULL,
            context_hash TEXT NOT NULL,
            model TEXT NOT NULL,
            prompt_version TEXT NOT NULL,
            thesis_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (mint, context_hash, model, prompt_version)
        );
        CREATE INDEX IF NOT EXISTS idx_social_theses_mint_time
            ON social_token_theses (mint, created_at DESC);
        """
    )
    checkpoint_columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(social_fetch_checkpoints)"
        )
    }
    if "query_hash" not in checkpoint_columns:
        connection.execute(
            "ALTER TABLE social_fetch_checkpoints ADD COLUMN query_hash TEXT"
        )
    post_columns = {
        row[1] for row in connection.execute("PRAGMA table_info(social_posts)")
    }
    if "processing_status" not in post_columns:
        connection.execute(
            "ALTER TABLE social_posts ADD COLUMN processing_status "
            "TEXT NOT NULL DEFAULT 'pending'"
        )
    connection.commit()


def save_fetch_coverage(
    connection,
    *,
    query_key,
    provider,
    status,
    pages=0,
    new_posts=0,
    next_page_pending=False,
    details=None,
):
    if status not in {"complete", "partial", "failed"}:
        raise ValueError(f"Unsupported social fetch status: {status!r}")
    if not isinstance(query_key, str) or not query_key:
        raise ValueError("Social fetch coverage requires a query key.")
    if not isinstance(provider, str) or not provider:
        raise ValueError("Social fetch coverage requires a provider name.")
    connection.execute(
        """INSERT INTO social_fetch_coverage
        (query_key,provider,attempted_at,status,pages,new_posts,
         next_page_pending,details_json)
        VALUES (?,?,?,?,?,?,?,?)
        ON CONFLICT(query_key) DO UPDATE SET
            provider=excluded.provider,
            attempted_at=excluded.attempted_at,
            status=excluded.status,
            pages=excluded.pages,
            new_posts=excluded.new_posts,
            next_page_pending=excluded.next_page_pending,
            details_json=excluded.details_json""",
        (
            query_key,
            provider,
            utc_now(),
            status,
            max(0, int(pages)),
            max(0, int(new_posts)),
            int(bool(next_page_pending)),
            json.dumps(details or {}, ensure_ascii=False, allow_nan=False),
        ),
    )
    connection.commit()


def upsert_post(connection, post, query_key):
    if not isinstance(post, dict) or not isinstance(post.get("id"), str):
        raise ValueError("Social post must have a string provider post ID.")
    text = post.get("text")
    if not isinstance(text, str) or not text:
        raise ValueError("Social post must contain its original text.")
    provider = post.get("_provider", "x")
    includes = post.get("_includes", {})
    users = {
        user.get("id"): user
        for user in includes.get("users", [])
        if isinstance(user, dict) and isinstance(user.get("id"), str)
    }
    author_id = post.get("author_id")
    user = post.get("_author_profile") or users.get(author_id, {})
    username = post.get("_username") or user.get("username") or user.get("handle")
    permalink = post.get("_permalink")
    if permalink is None and provider == "x" and username:
        permalink = f"https://x.com/{username}/status/{post['id']}"
    published_at = _normalize_timestamp(
        post.get("created_at") or post.get("published_at")
    )
    profile = (
        dict(user)
        if provider == "bluesky" and isinstance(user, dict)
        else {
            key: user.get(key)
            for key in ("username", "name", "description", "created_at",
                        "verified", "public_metrics", "protected")
            if key in user
        }
    )
    metrics = post.get("public_metrics")
    entities = post.get("entities")
    content = {
        "post_id": post["id"],
        "text": text,
        "author_id": author_id,
        "username": username,
        "published_at": published_at,
        "provider": provider,
        "permalink": permalink,
        "profile": profile,
        "metrics": metrics if isinstance(metrics, dict) else {},
        "entities": entities if isinstance(entities, dict) else {},
    }
    content_hash = hashlib.sha256(
        json.dumps(
            content, sort_keys=True, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
    ).hexdigest()
    previous = connection.execute(
        "SELECT content_hash FROM social_posts WHERE post_id=?",
        (post["id"],),
    ).fetchone()
    if previous and previous["content_hash"] != content_hash:
        connection.execute(
            "DELETE FROM social_post_narratives WHERE post_id=?",
            (post["id"],),
        )
        connection.execute(
            "DELETE FROM social_post_analyses WHERE post_id=?",
            (post["id"],),
        )
    connection.execute(
        """INSERT INTO social_posts
        (post_id,provider,text,author_id,username,published_at,permalink,
         profile_json,metrics_json,entities_json,content_hash,query_key,
         ingested_at,raw_json,processing_status)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?, 'pending')
        ON CONFLICT(post_id) DO UPDATE SET
            provider=excluded.provider,
            text=excluded.text,
            author_id=excluded.author_id,
            username=excluded.username,
            published_at=excluded.published_at,
            permalink=excluded.permalink,
            profile_json=excluded.profile_json,
            metrics_json=excluded.metrics_json,
            entities_json=excluded.entities_json,
            content_hash=excluded.content_hash,
            raw_json=excluded.raw_json,
            processing_status=CASE
                WHEN social_posts.content_hash<>excluded.content_hash
                THEN 'pending'
                ELSE social_posts.processing_status
            END""",
        (
            post["id"],
            provider,
            text,
            author_id,
            username,
            published_at,
            permalink,
            json.dumps(profile, ensure_ascii=False),
            json.dumps(metrics if isinstance(metrics, dict) else {}),
            json.dumps(entities if isinstance(entities, dict) else {}),
            content_hash,
            query_key,
            utc_now(),
            json.dumps(post.get("_raw", post), ensure_ascii=False),
        ),
    )
    connection.execute(
        """INSERT OR IGNORE INTO social_post_queries
        (post_id,query_key,first_seen_at) VALUES (?,?,?)""",
        (post["id"], query_key, utc_now()),
    )
    if author_id:
        connection.execute(
            """INSERT INTO social_authors
            (author_id,username,profile_json,first_seen_at,last_seen_at)
            VALUES (?,?,?,?,?)
            ON CONFLICT(author_id) DO UPDATE SET
                username=excluded.username,
                profile_json=excluded.profile_json,
                last_seen_at=excluded.last_seen_at""",
            (
                author_id,
                username,
                json.dumps(profile, ensure_ascii=False),
                utc_now(),
                utc_now(),
            ),
        )
    source_endpoint = post.get("_source_endpoint")
    raw_payload = post.get("_raw", post)
    if isinstance(source_endpoint, str):
        raw_payload = {
            "post": raw_payload,
            "source_endpoint": source_endpoint,
            "request_stage": post.get("_request_stage"),
        }
        connection.execute(
            "UPDATE social_posts SET raw_json=? WHERE post_id=?",
            (json.dumps(raw_payload, ensure_ascii=False), post["id"]),
        )


def get_checkpoint(connection, query_key):
    row = connection.execute(
        """SELECT query_hash,since_id,next_token,last_published_at
        FROM social_fetch_checkpoints WHERE query_key=?""",
        (query_key,),
    ).fetchone()
    if row is None:
        return {
            "query_hash": None,
            "since_id": None,
            "next_token": None,
            "last_published_at": None,
        }
    return dict(row)


def save_checkpoint(
    connection, query_key, *, query_hash=None, since_id=None, next_token=None,
    last_published_at=None,
):
    connection.execute(
        """INSERT INTO social_fetch_checkpoints
        (query_key,query_hash,since_id,next_token,last_published_at,updated_at)
        VALUES (?,?,?,?,?,?)
        ON CONFLICT(query_key) DO UPDATE SET
            since_id=CASE
                WHEN excluded.query_hash IS NOT NULL
                  AND social_fetch_checkpoints.query_hash IS NOT excluded.query_hash
                THEN excluded.since_id
                ELSE COALESCE(excluded.since_id,since_id)
            END,
            query_hash=COALESCE(excluded.query_hash,query_hash),
            next_token=excluded.next_token,
            last_published_at=CASE
                WHEN excluded.query_hash IS NOT NULL
                  AND social_fetch_checkpoints.query_hash IS NOT excluded.query_hash
                THEN excluded.last_published_at
                ELSE COALESCE(excluded.last_published_at,last_published_at)
            END,
            updated_at=excluded.updated_at""",
        (
            query_key,
            query_hash,
            since_id,
            next_token,
            last_published_at,
            utc_now(),
        ),
    )


def set_catalyst_status(
    connection, catalyst_key, status, *, verification_evidence
):
    allowed = {"unknown", "unverified", "confirmed", "completed",
               "cancelled", "contradicted"}
    if status not in allowed:
        raise ValueError(f"Unsupported catalyst status: {status!r}")
    if (
        not isinstance(verification_evidence, list)
        or not verification_evidence
        or any(not isinstance(item, dict) for item in verification_evidence)
    ):
        raise ValueError("Status changes require explicit verification evidence.")
    for item in verification_evidence:
        url = item.get("source_url")
        if not isinstance(url, str) or not url.startswith("https://"):
            raise ValueError(
                "Verification evidence must include an HTTPS source_url."
            )
        if status in {"confirmed", "completed", "cancelled"} and (
            item.get("official") is not True
        ):
            raise ValueError(
                f"Catalyst status {status!r} requires evidence marked official."
            )
    prior = connection.execute(
        "SELECT status FROM social_catalysts WHERE catalyst_key=?",
        (catalyst_key,),
    ).fetchone()
    if prior is None:
        raise KeyError(f"Unknown catalyst: {catalyst_key}")
    changed_at = utc_now()
    payload = json.dumps(verification_evidence, ensure_ascii=False)
    source_quality = (
        "official-source-evidence"
        if any(item.get("official") is True for item in verification_evidence)
        else "external-source-evidence"
    )
    connection.execute(
        """INSERT INTO social_catalyst_status_history
        (catalyst_key,prior_status,new_status,verification_evidence_json,changed_at)
        VALUES (?,?,?,?,?)""",
        (catalyst_key, prior["status"], status, payload, changed_at),
    )
    cursor = connection.execute(
        """UPDATE social_catalysts SET status=?,source_quality=?,
           verification_evidence_json=?,updated_at=? WHERE catalyst_key=?""",
        (
            status,
            source_quality,
            payload,
            changed_at,
            catalyst_key,
        ),
    )
    if cursor.rowcount == 0:
        raise KeyError(f"Unknown catalyst: {catalyst_key}")
