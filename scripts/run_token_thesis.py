import argparse
import json
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dotenv import load_dotenv

load_dotenv(ROOT / ".env", override=False)

from app.social_research import SocialAnalysisError
from app.social_research import analyze_unprocessed_posts
from app.thesis import build_candidate_thesis
from app.db import connect_runtime as connect_hunter_database, run_write_transaction
from app.social_research import (
    configured_groq_models,
    next_configured_groq_api_key,
)
from app.social_evidence import connect_social_store


def main(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "Generate a read-only, evidence-grounded token thesis with Groq."
        )
    )
    parser.add_argument("--mint", required=True)
    parser.add_argument("--snapshot-id", type=int)
    parser.add_argument(
        "--database",
        default=str(ROOT / "data" / "hunter.db"),
        help="Hunter database to read; opened in SQLite read-only mode.",
    )
    parser.add_argument(
        "--social-store",
        help=(
            "Optional separate social evidence database; it cannot be the "
            "Hunter database."
        ),
    )
    args = parser.parse_args(argv)
    database = Path(args.database).expanduser().resolve()
    if not database.is_file():
        parser.error(f"Database does not exist: {database}")
    connection = sqlite3.connect(
        f"{database.as_uri()}?mode=ro",
        uri=True,
        timeout=10,
    )
    connection.row_factory = sqlite3.Row
    quota_connection = connect_hunter_database(database)
    try:
        callout = connection.execute(
            """SELECT 1 FROM automatic_callouts
               WHERE mint=? AND delivery_status='sent'
                 AND (? IS NULL OR snapshot_id=?)
               LIMIT 1""",
            (args.mint, args.snapshot_id, args.snapshot_id),
        ).fetchone()
        if callout is None:
            raise ValueError(
                "Thesis generation is limited to coins with a delivered "
                "automatic callout matching the requested snapshot."
            )
        model = configured_groq_models()[1]
        api_key, _ = run_write_transaction(
            quota_connection,
            "select_groq_key_for_cli_thesis",
            lambda: next_configured_groq_api_key(
                quota_connection, "cli_token_thesis", model=model,
                estimated_tokens=5200,
            ),
            component="groq_quota",
        )
        if api_key is None:
            raise RuntimeError("No Groq key currently has available quota.")
        social_connection = connect_social_store(
            args.social_store, timeout=10, hunter_database_path=database
        )
        if social_connection is None:
            raise RuntimeError("Could not open the social evidence store.")
        try:
            social_analysis = analyze_unprocessed_posts(
                social_connection,
                mint=args.mint,
                batch_size=1,
                max_batches=1,
                callout_x_only=True,
                generate_narratives=False,
                interpret_attention=False,
                groq_api_key=api_key,
                quota_connection=quota_connection,
            )
        finally:
            social_connection.close()
        result = build_candidate_thesis(
            connection,
            args.mint,
            snapshot_id=args.snapshot_id,
            social_store_path=args.social_store,
            generate_groq_thesis=True,
            groq_api_key=api_key,
            reasoning_model=model,
            quota_connection=quota_connection,
        )
        result["social_post_analysis"] = social_analysis
    except (SocialAnalysisError, ValueError, RuntimeError) as error:
        print(f"Token thesis did not complete: {error}", file=sys.stderr)
        return 1
    finally:
        connection.close()
        quota_connection.close()
    print(json.dumps(result, ensure_ascii=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
