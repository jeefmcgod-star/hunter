import argparse
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from dotenv import load_dotenv


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app import db, rugcheck_logger
from app.callouts import (
    callout_digest,
    get_queued_callouts,
    initialize_callouts,
    mark_callout_console_printed,
    scan_new_snapshots,
)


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


def _stop_children(children):
    for name, process in reversed(children):
        if process.poll() is None:
            print(f"Stopping {name}...", flush=True)
            try:
                if os.name == "nt":
                    process.send_signal(signal.CTRL_BREAK_EVENT)
                else:
                    process.send_signal(signal.SIGINT)
            except OSError:
                process.terminate()
    for name, process in reversed(children):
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


def _scan_and_print_console_callouts():
    try:
        scan_new_snapshots()
        queued = get_queued_callouts()
        for callout in queued:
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
            mark_callout_console_printed(callout["id"])
    except Exception as error:
        print(f"Error during console callout scan: {error}", flush=True)


def _print_callout_scorecard():
    try:
        recent, best, outcome_stats, all_callouts = callout_digest()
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
            peak_m = r.get("peak_mcap")
            peak_str = f"${peak_m:,.2f}" if isinstance(peak_m, (int, float)) else "n/a"
            print(f" • Token: `{mint}` | Called At: {mcap_str} ({price_str}) | Highest Peak So Far: {peak_str}", flush=True)

        if best:
            perf, basis, record = best
            mint = record.get("mint", "unknown")
            print(f"\nHighest Peak Observed (24h resolved): {perf:+.2f}% by {basis} (`{mint}`)", flush=True)
        else:
            highest_so_far = None
            for r in all_callouts:
                entry = r.get("entry_mcap") or r.get("entry_price")
                peak = r.get("peak_mcap") or r.get("peak_price")
                if entry and peak and entry > 0:
                    pct = (peak / entry - 1) * 100
                    if highest_so_far is None or pct > highest_so_far[0]:
                        highest_so_far = (pct, r.get("mint"))
            if highest_so_far:
                print(f"\nHighest Peak So Far (window open): {highest_so_far[0]:+.2f}% (`{highest_so_far[1]}`)", flush=True)
            else:
                print("\nHighest Peak Observed: n/a (insufficient subsequent market observations)", flush=True)

        win_rate = outcome_stats.get("win_rate_pct")
        if win_rate is not None:
            print(f"Win Rate: {win_rate:.1f}% ({outcome_stats['wins']}/{outcome_stats['resolved']} resolved)", flush=True)
        else:
            print(f"Win Rate: Pending ({outcome_stats.get('pending', len(all_callouts))} callouts currently in 24h observation window)", flush=True)

        avg_return = outcome_stats.get("average_peak_return_pct")
        if avg_return is not None:
            print(f"Average Return Rate: {avg_return:+.2f}%", flush=True)
        else:
            print("Average Return Rate: Pending (waiting for 24h outcome window)", flush=True)
        print("=" * 65 + "\n", flush=True)
    except Exception as error:
        print(f"Error preparing callout scorecard: {error}", flush=True)


def main():
    parser = argparse.ArgumentParser(
        description="Run Hunter's coordinated service set."
    )
    parser.add_argument(
        "--no-discord",
        action="store_true",
        help="Do not start the Discord bot or its automatic callout delivery task.",
    )
    parser.add_argument(
        "--no-rugcheck",
        action="store_true",
        help="Do not start the RugCheck polling worker.",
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
    options = parser.parse_args()
    include_discord = not options.no_discord
    _validate_configuration(require_discord=include_discord)
    os.environ.pop(db.SCHEMA_BOOTSTRAPPED_ENV, None)
    _initialize_runtime_schemas(include_callouts=True)
    children = []
    deadline = (
        time.monotonic() + options.duration_seconds
        if options.duration_seconds is not None else None
    )
    last_scan_at = 0.0
    try:
        for name, script in _services_for_run(
            include_discord, include_rugcheck=not options.no_rugcheck
        ):
            child_environment = os.environ.copy()
            child_environment["HUNTER_SUPERVISED"] = "1"
            child_environment[db.SCHEMA_BOOTSTRAPPED_ENV] = "1"
            process = subprocess.Popen(
                _service_command(script),
                cwd=ROOT,
                env=child_environment,
                creationflags=(
                    subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
                ),
            )
            children.append((name, process))
            print(f"Started {name} (PID {process.pid}).", flush=True)

        while deadline is None or time.monotonic() < deadline:
            for name, process in children:
                return_code = process.poll()
                if return_code is not None:
                    raise RuntimeError(
                        f"{name} exited unexpectedly with status {return_code}."
                    )
            if options.console_callouts and time.monotonic() - last_scan_at >= 15:
                _scan_and_print_console_callouts()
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
            _scan_and_print_console_callouts()
            _print_callout_scorecard()


if __name__ == "__main__":
    main()
