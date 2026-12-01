import argparse
import logging
import os
import signal
import sqlite3
import subprocess
import sys
from threading import Event, Thread
import time
from pathlib import Path
from logging.handlers import RotatingFileHandler

from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
load_dotenv(ROOT / ".env", override=False)

from app.runtime_lock import (
    ALREADY_RUNNING_EXIT_CODE,
    ProcessAlreadyRunningError,
    ProcessLock,
    record_runtime_process,
    runtime_lock_path,
)

_BOOTSTRAP_SUPERVISOR_LOCK = None
if __name__ == "__main__":
    _bootstrap_lock_path = runtime_lock_path(ROOT, "supervisor")
    _BOOTSTRAP_SUPERVISOR_LOCK = ProcessLock(_bootstrap_lock_path)
    try:
        _BOOTSTRAP_SUPERVISOR_LOCK.acquire()
    except ProcessAlreadyRunningError as error:
        record_runtime_process(
            ROOT,
            "supervisor",
            os.getenv("HUNTER_DB_PATH") or ROOT / "data" / "hunter.db",
            _bootstrap_lock_path,
            "rejected",
            error=error,
        )
        print(f"Hunter is already running: {error}", file=sys.stderr, flush=True)
        raise SystemExit(2)

from app import db, rugcheck_logger
from app.callouts import (
    callout_digest,
    get_callout_thesis_result,
    get_queued_callouts,
    initialize_callouts,
    CALLOUT_THESIS_TIMEOUT_SECONDS,
    mark_callout_console_printed,
    process_next_callout_thesis_job,
    scan_new_snapshots,
)

LOGGER = logging.getLogger(__name__)
SERVICE_RESTART_BASE_SECONDS = 5
SERVICE_RESTART_MAX_SECONDS = 60
_CONSOLE_CALLOUT_PREVIEWS = set()

SERVICES = (
    ("Discord bot", ROOT / "scripts" / "run_discord_bot.py"),
    ("collector", ROOT / "scripts" / "run_collector.py"),
    ("RugCheck logger", ROOT / "scripts" / "run_rugcheck_logger.py"),
)


def _validate_configuration(require_discord=True):
    load_dotenv(ROOT / ".env", override=False)
    if not require_discord:
        return
    if not os.getenv("DISCORD_BOT_TOKEN", "").strip():
        raise RuntimeError("DISCORD_BOT_TOKEN must be configured before startup.")
    channel_id = os.getenv("HUNTER_CALLOUT_CHANNEL_ID", "").strip()
    if not channel_id.isdigit() or int(channel_id) <= 0:
        raise RuntimeError(
            "HUNTER_CALLOUT_CHANNEL_ID must be a positive Discord channel ID."
        )
    test_channel_id = os.getenv(
        "HUNTER_TEST_ONLY_CALLOUT_CHANNEL_ID", ""
    ).strip()
    if not test_channel_id.isdigit() or int(test_channel_id) <= 0:
        raise RuntimeError(
            "HUNTER_TEST_ONLY_CALLOUT_CHANNEL_ID must be a positive "
            "Discord channel ID."
        )


def _stop_children(children):
    for name, process in reversed(children):
        if process is None:
            continue
        if process.poll() is None:
            LOGGER.info("Stopping Hunter service %s pid=%s.", name, process.pid)
            print(f"Stopping {name}...", flush=True)
            try:
                if os.name == "nt":
                    process.send_signal(signal.CTRL_BREAK_EVENT)
                else:
                    process.send_signal(signal.SIGINT)
            except OSError:
                process.terminate()
    for name, process in reversed(children):
        if process is None:
            continue
        if process.poll() is None:
            try:
                process.wait(timeout=10)
            except KeyboardInterrupt:
                print(
                    f"Shutdown interrupted while waiting for {name}; "
                    "continuing graceful shutdown.",
                    flush=True,
                )
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    print(
                        f"{name} did not stop after the second wait; terminating it.",
                        flush=True,
                    )
                    process.kill()
                    process.wait()
            except subprocess.TimeoutExpired:
                print(f"{name} did not stop promptly; terminating its process.", flush=True)
                process.kill()
                process.wait()
        LOGGER.info(
            "Hunter service stopped name=%s pid=%s exit_status=%s",
            name, process.pid, process.poll(),
        )


def _initialize_runtime_schemas(include_callouts=True):
    connection = db.connect(db.DB_PATH)
    connection.close()
    if include_callouts:
        initialize_callouts()
    rugcheck_logger.initialize_schema()


def _services_for_run(include_discord, include_rugcheck=True):
    return tuple(
        (name, script) for name, script in SERVICES
        if (include_discord or name != "Discord bot")
        and (include_rugcheck or name != "RugCheck logger")
    )


def _service_command(script):
    return [sys.executable, str(script)]


def _service_restart_delay(attempt):
    return min(
        SERVICE_RESTART_MAX_SECONDS,
        SERVICE_RESTART_BASE_SECONDS * (2 ** min(attempt - 1, 4)),
    )


def _start_service(script):
    child_environment = os.environ.copy()
    child_environment["HUNTER_SUPERVISED"] = "1"
    child_environment[db.SCHEMA_BOOTSTRAPPED_ENV] = "1"
    return subprocess.Popen(
        _service_command(script),
        cwd=ROOT,
        env=child_environment,
        creationflags=(
            subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
        ),
    )


def _service_lock_is_held(script):
    service_names = {
        "run_discord_bot": "discord-bot",
        "run_collector": "collector",
        "run_rugcheck_logger": "rugcheck",
    }
    service = service_names.get(script.stem)
    if service is None:
        return False
    lock = ProcessLock(runtime_lock_path(ROOT, service))
    try:
        lock.acquire()
    except ProcessAlreadyRunningError:
        return True
    lock.close()
    return False


def _configure_runtime_logging():
    log_directory = ROOT / "logs"
    log_directory.mkdir(parents=True, exist_ok=True)
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s %(levelname)s %(name)s %(message)s",
            handlers=[
                RotatingFileHandler(
                    log_directory / "hunter_runtime.log",
                    maxBytes=10 * 1024 * 1024,
                    backupCount=3,
                    encoding="utf-8",
                ),
            ],
        )


def _positive_seconds(value):
    try:
        seconds = int(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            "duration must be a positive integer number of seconds"
        ) from error
    if seconds < 1:
        raise argparse.ArgumentTypeError(
            "duration must be a positive integer number of seconds"
        )
    return seconds


def _scan_and_print_console_callouts(*, consume_queue=True):
    try:
        # When Discord is running, its dispatcher owns queued delivery. The
        # console option is only a read-only preview; marking the row sent here
        # would race Discord and suppress the actual message.
        if consume_queue:
            scan_new_snapshots()
        queued = get_queued_callouts()
        for callout in queued:
            callout_id = callout.get("id")
            if not consume_queue and callout_id in _CONSOLE_CALLOUT_PREVIEWS:
                continue
            mint = callout.get("mint", "unknown")
            stage = callout.get("stage", "unknown")
            entry_mcap = callout.get("entry_mcap")
            entry_price = callout.get("entry_price")
            mcap_str = f"${entry_mcap:,.2f}" if isinstance(entry_mcap, (int, float)) else "n/a"
            price_str = f"${entry_price:.8f}" if isinstance(entry_price, (int, float)) else "n/a"
            print(
                f"\n[CALLOUT] Token CA: {mint} | Stage: {stage} | Market Called At: Mcap {mcap_str}, Price {price_str}\n",
                flush=True,
            )
            if consume_queue:
                mark_callout_console_printed(callout_id)
            else:
                _CONSOLE_CALLOUT_PREVIEWS.add(callout_id)
    except Exception as error:
        print(f"Error during console callout scan: {error}", flush=True)


def _print_callout_scorecard():
    try:
        recent, _best, outcome_stats, all_callouts = callout_digest()
        print("\n" + "=" * 65, flush=True)
        print("HUNTER CALLOUT SCORECARD (LIVE TEST)", flush=True)
        print("=" * 65, flush=True)
        print(f"Total Callouts Triggered: {len(all_callouts)}", flush=True)
        for r in all_callouts:
            mint = r.get("mint", "unknown")
            mcap = r.get("entry_mcap")
            price = r.get("entry_price")
            mcap_str = f"${mcap:,.2f}" if isinstance(mcap, (int, float)) else "n/a"
            price_str = f"${price:.8f}" if isinstance(price, (int, float)) else "n/a"
            print(
                f" ? Token: `{mint}` | Callout mcap: {mcap_str} ({price_str})",
                flush=True,
            )

        win_rate = outcome_stats.get("win_rate_pct")
        if win_rate is not None:
            print(f"Win Rate: {win_rate:.1f}% ({outcome_stats['wins']}/{outcome_stats['resolved']} resolved)", flush=True)
        else:
            print(f"Win Rate: Pending ({outcome_stats.get('pending', len(all_callouts))} callouts currently in 24h observation window)", flush=True)

        avg_return = outcome_stats.get("average_24h_outcome_return_pct")
        if avg_return is not None:
            print(f"Average 24h Outcome Return: {avg_return:+.2f}%", flush=True)
        else:
            print("Average 24h Outcome Return: Pending (waiting for 24h outcomes)", flush=True)
        print("=" * 65 + "\n", flush=True)
    except Exception as error:
        print(f"Error preparing callout scorecard: {error}", flush=True)


def _console_thesis_worker(stop_event):
    while True:
        try:
            callout_id = process_next_callout_thesis_job()
            if callout_id:
                result = get_callout_thesis_result(callout_id)
                mint = (
                    result.get("callout_mint", "unknown")
                    if isinstance(result, dict) else "unknown"
                )
                entry_mcap = (
                    result.get("entry_mcap")
                    if isinstance(result, dict) else None
                )
                mcap_str = (
                    f"${entry_mcap:,.2f}"
                    if isinstance(entry_mcap, (int, float)) else "n/a"
                )
                if isinstance(result, dict) and result.get("status") == "generated":
                    analysis = result.get("analysis", {})
                    confidence = analysis.get("confidence", {})
                    confidence_level = str(
                        confidence.get("level", "unavailable")
                    ).upper()
                    positive_points = analysis.get("positive_points")
                    if isinstance(positive_points, list) and positive_points:
                        thesis_text = "\n".join(
                            f"• {item.get('text')}"
                            for item in positive_points[:3]
                            if isinstance(item, dict) and item.get("text")
                        )
                    else:
                        core_thesis = analysis.get(
                            "core_thesis", "Thesis unavailable"
                        )
                        thesis_text = (
                            core_thesis.get("text")
                            if isinstance(core_thesis, dict) else core_thesis
                        )
                    print(
                        f"\n[THESIS] Mint: {mint} | "
                        f"Callout {callout_id}\n"
                        f"{thesis_text}\n"
                        "Evidence confidence (thesis support, not price/profit odds): "
                        f"{confidence_level} — "
                        f"{confidence.get('basis', 'No basis returned.')}",
                        flush=True,
                    )
                elif isinstance(result, dict) and result.get("status") == "pending":
                    print(
                        f"\n[THESIS] Mint: {mint} | Entry Mcap: {mcap_str} | "
                        f"Callout {callout_id}: retry queued.",
                        flush=True,
                    )
                else:
                    print(
                        f"\n[THESIS] Mint: {mint} | Entry Mcap: {mcap_str} | "
                        f"Callout {callout_id}: "
                        "unavailable; check the local Hunter log and job status.",
                        flush=True,
                    )
        except Exception as error:
            details = type(error).__name__
            if isinstance(error, sqlite3.Error):
                details = (
                    f"{type(error).__name__}: {error} "
                    f"(sqlite_errorcode={getattr(error, 'sqlite_errorcode', None)}, "
                    f"sqlite_errorname={getattr(error, 'sqlite_errorname', None)})"
                )
                LOGGER.exception("Post-callout thesis worker database error")
            else:
                LOGGER.error(
                    "Post-callout thesis worker error_type=%s",
                    type(error).__name__,
                )
            print(
                "Post-callout thesis worker error: "
                f"{details}.",
                flush=True,
            )
            callout_id = None
        if stop_event.is_set() and not callout_id:
            return
        stop_event.wait(10 if callout_id else 5)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Run Hunter's coordinated service set."
    )
    parser.add_argument(
        "--no-discord",
        action="store_true",
        help=(
            "Do not start Discord. The collector and RugCheck logger still "
            "run unless separately disabled."
        ),
    )
    parser.add_argument(
        "--no-rugcheck",
        action="store_true",
        help="Do not start the RugCheck logger child process.",
    )
    parser.add_argument(
        "--console-callouts",
        action="store_true",
        help="Scan snapshots periodically and display callouts in the terminal.",
    )
    parser.add_argument(
        "--duration-seconds",
        type=_positive_seconds,
        help="Stop the supervised services after this many seconds.",
    )
    options = parser.parse_args(argv)
    lock_path = runtime_lock_path(ROOT, "supervisor")
    lock = _BOOTSTRAP_SUPERVISOR_LOCK
    if lock is None:
        lock = ProcessLock(lock_path)
        try:
            lock.acquire()
        except ProcessAlreadyRunningError as error:
            record_runtime_process(
                ROOT, "supervisor", db.DB_PATH, lock_path, "rejected",
                error=error,
            )
            print(f"Hunter is already running: {error}", file=sys.stderr, flush=True)
            return 2
    record_runtime_process(
        ROOT, "supervisor", db.DB_PATH, lock_path, "acquired"
    )
    try:
        _run_services(options)
    finally:
        lock.close()
    return 0


def _run_services(options):
    _configure_runtime_logging()
    include_discord = not options.no_discord
    _validate_configuration(require_discord=include_discord)
    os.environ.pop(db.SCHEMA_BOOTSTRAPPED_ENV, None)
    _initialize_runtime_schemas(include_callouts=True)
    children = []
    thesis_worker_stop = None
    thesis_worker = None
    deadline = (
        time.monotonic() + options.duration_seconds
        if options.duration_seconds is not None else None
    )
    last_scan_at = 0.0
    restart_attempts = {}
    service_scripts = dict(_services_for_run(
        include_discord,
        include_rugcheck=not options.no_rugcheck,
    ))
    try:
        for name, script in service_scripts.items():
            process = _start_service(script)
            children.append((name, process))
            print(f"Started {name} (PID {process.pid}).", flush=True)

        if options.console_callouts and not include_discord:
            thesis_worker_stop = Event()
            thesis_worker = Thread(
                target=_console_thesis_worker,
                args=(thesis_worker_stop,),
                name="hunter-console-thesis",
                daemon=True,
            )
            thesis_worker.start()

        while deadline is None or time.monotonic() < deadline:
            for child_index, (name, process) in enumerate(tuple(children)):
                if process is None:
                    if _service_lock_is_held(service_scripts[name]):
                        continue
                    try:
                        restarted = _start_service(service_scripts[name])
                    except OSError:
                        LOGGER.exception(
                            "Could not restart Hunter service %s.", name
                        )
                        continue
                    children[child_index] = (name, restarted)
                    LOGGER.info(
                        "Restarted Hunter service %s after its external "
                        "owner released the runtime lock pid=%s",
                        name, restarted.pid,
                    )
                    print(
                        f"Restarted {name} (PID {restarted.pid}).",
                        flush=True,
                    )
                    continue
                return_code = process.poll()
                if return_code is not None:
                    if (
                        return_code == ALREADY_RUNNING_EXIT_CODE
                        and _service_lock_is_held(service_scripts[name])
                    ):
                        LOGGER.info(
                            "%s launch skipped because another process "
                            "already owns its runtime lock; monitoring it.",
                            name,
                        )
                        children[child_index] = (name, None)
                        continue
                    attempt = restart_attempts.get(name, 0) + 1
                    restart_attempts[name] = attempt
                    delay = _service_restart_delay(attempt)
                    LOGGER.error(
                        "%s exited unexpectedly status=%s; restarting in %ss "
                        "attempt=%s",
                        name, return_code, delay, attempt,
                    )
                    if (
                        deadline is not None
                        and time.monotonic() + delay >= deadline
                    ):
                        remaining = max(0, deadline - time.monotonic())
                        print(
                            f"{name} restart postponed until the next run.",
                            flush=True,
                        )
                        time.sleep(remaining)
                        break
                    time.sleep(delay)
                    try:
                        restarted = _start_service(
                            service_scripts[name]
                        )
                    except OSError:
                        LOGGER.exception(
                            "Could not restart Hunter service %s.", name
                        )
                        continue
                    children[child_index] = (name, restarted)
                    LOGGER.info(
                        "Restarted Hunter service %s pid=%s attempt=%s",
                        name, restarted.pid, attempt,
                    )
                    print(
                        f"Restarted {name} (PID {restarted.pid}).",
                        flush=True,
                    )
                    continue
            if options.console_callouts and time.monotonic() - last_scan_at >= 15:
                _scan_and_print_console_callouts(
                    consume_queue=not include_discord
                )
                last_scan_at = time.monotonic()
            time.sleep(min(1, max(0, deadline - time.monotonic()))
                       if deadline is not None else 1)
        if deadline is not None:
            print("Canary duration reached; stopping services.", flush=True)
    except KeyboardInterrupt:
        print("Shutdown requested.", flush=True)
    finally:
        _stop_children(children)
        if options.console_callouts:
            _scan_and_print_console_callouts(
                consume_queue=not include_discord
            )
        if thesis_worker_stop is not None:
            thesis_worker_stop.set()
        if thesis_worker is not None:
            thesis_worker.join(
                timeout=CALLOUT_THESIS_TIMEOUT_SECONDS + 5
            )
        if options.console_callouts:
            _print_callout_scorecard()


if __name__ == "__main__":
    main()
