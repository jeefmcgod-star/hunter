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
from app.thesis import build_candidate_thesis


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
        help="Optional social evidence store, opened read-only.",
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
    try:
        result = build_candidate_thesis(
            connection,
            args.mint,
            snapshot_id=args.snapshot_id,
            social_store_path=args.social_store,
            generate_groq_thesis=True,
        )
    except (SocialAnalysisError, ValueError, RuntimeError) as error:
        print(f"Token thesis did not complete: {error}", file=sys.stderr)
        return 1
    finally:
        connection.close()
    print(json.dumps(result, ensure_ascii=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
