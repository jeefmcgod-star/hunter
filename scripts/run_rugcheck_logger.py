import logging
import sys
from pathlib import Path
from logging.handlers import RotatingFileHandler

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env", override=False)

from app.db import DB_PATH
from app.rugcheck_logger import run_forever
from app.runtime_lock import (
    already_running_exit_code,
    ProcessAlreadyRunningError,
    ProcessLock,
    record_runtime_process,
    runtime_lock_path,
)


if __name__ == "__main__":
    log_directory = ROOT / "logs"
    log_directory.mkdir(parents=True, exist_ok=True)
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            handlers=[RotatingFileHandler(
                log_directory / "rugcheck_runtime.log",
                maxBytes=10 * 1024 * 1024,
                backupCount=3,
                encoding="utf-8",
            )],
        )
    lock_path = runtime_lock_path(ROOT, "rugcheck")
    lock = ProcessLock(lock_path)
    try:
        lock.acquire()
    except ProcessAlreadyRunningError as error:
        record_runtime_process(
            ROOT, "rugcheck", DB_PATH, lock_path, "rejected",
            error=error,
        )
        logging.getLogger(__name__).info(
            "RugCheck logger already running; duplicate launch skipped."
        )
        print(
            f"RugCheck logger already running; skipping duplicate launch: {error}",
            flush=True,
        )
        raise SystemExit(already_running_exit_code()) from None
    record_runtime_process(
        ROOT, "rugcheck", DB_PATH, lock_path, "acquired"
    )
    try:
        run_forever()
    finally:
        lock.close()
