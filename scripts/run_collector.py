import ctypes
import logging
import os
import signal
import sys
from threading import Event
from pathlib import Path
from logging.handlers import RotatingFileHandler

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env", override=False)

from app.db import DB_PATH
from app.runtime_lock import (
    already_running_exit_code,
    ProcessAlreadyRunningError,
    ProcessLock,
    record_runtime_process,
    runtime_lock_path,
)


def main():
    log_directory = ROOT / "logs"
    log_directory.mkdir(parents=True, exist_ok=True)
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            handlers=[RotatingFileHandler(
                log_directory / "collector_runtime.log",
                maxBytes=10 * 1024 * 1024,
                backupCount=3,
                encoding="utf-8",
            )],
        )
    stop_event = Event()
    handled_signals = [signal.SIGINT]
    if hasattr(signal, "SIGBREAK"):
        handled_signals.append(signal.SIGBREAK)

    def request_shutdown(_signum, _frame):
        stop_event.set()

    previous_handlers = {
        signum: signal.getsignal(signum) for signum in handled_signals
    }
    keep_awake = os.name == "nt"
    lock_path = runtime_lock_path(ROOT, "collector")
    process_lock = ProcessLock(lock_path)
    try:
        try:
            process_lock.acquire()
        except ProcessAlreadyRunningError as error:
            record_runtime_process(
                ROOT, "collector", DB_PATH, lock_path, "rejected",
                error=error,
            )
            logging.getLogger(__name__).info(
                "Collector already running; duplicate launch skipped."
            )
            print(
                f"Collector already running; skipping duplicate launch: {error}",
                flush=True,
            )
            return already_running_exit_code()
        record_runtime_process(
            ROOT, "collector", DB_PATH, lock_path, "acquired"
        )
        for signum in handled_signals:
            signal.signal(signum, request_shutdown)
        if keep_awake:
            ctypes.windll.kernel32.SetThreadExecutionState(0x80000001)
        from app.collector import run_forever

        run_forever(stop_event)
    finally:
        stop_event.set()
        if keep_awake:
            ctypes.windll.kernel32.SetThreadExecutionState(0x80000000)
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
        process_lock.close()


if __name__ == "__main__":
    raise SystemExit(main() or 0)
