import errno
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

if os.name == "nt":
    import msvcrt
else:
    import fcntl


class ProcessAlreadyRunningError(RuntimeError):
    pass


ALREADY_RUNNING_EXIT_CODE = 73


def already_running_exit_code():
    """Return a benign code for manual launches and a supervisor signal."""
    return (
        ALREADY_RUNNING_EXIT_CODE
        if os.getenv("HUNTER_SUPERVISED") == "1" else 0
    )


def runtime_lock_path(project_root, service):
    project_root = Path(project_root).resolve()
    return project_root / "data" / f"hunter.{service}.lock"


def _safe_command_line(arguments):
    redacted = []
    redact_next = False
    for argument in arguments:
        value = str(argument)
        if redact_next:
            redacted.append("[REDACTED]")
            redact_next = False
            continue
        if re.match(
            r"(?i)^--(?:token|api[-_]?key|secret|password|authorization)(?:=|$)",
            value,
        ):
            if "=" in value:
                name, _ = value.split("=", 1)
                redacted.append(f"{name}=[REDACTED]")
            else:
                redacted.append(value)
                redact_next = True
            continue
        value = re.sub(
            r"(?i)([?&](?:api[-_]?key|token|secret|password)=)[^&\s]+",
            r"\1[REDACTED]",
            value,
        )
        redacted.append(value)
    return redacted


def record_runtime_process(
    project_root,
    service,
    database_path,
    lock_path,
    lock_status,
    *,
    error=None,
):
    project_root = Path(project_root).resolve()
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": service,
        "lock_status": lock_status,
        "pid": os.getpid(),
        "parent_pid": os.getppid(),
        "executable_path": str(Path(sys.executable).resolve()),
        "command_line": _safe_command_line(
            [sys.executable, *sys.argv]
        ),
        "cwd": os.getcwd(),
        "project_root": str(project_root),
        "database_path": str(Path(database_path).expanduser().resolve()),
        "lock_path": str(Path(lock_path).resolve()),
    }
    if error is not None:
        record["error"] = {
            "type": type(error).__name__,
            "message": str(error),
        }
    log_path = project_root / "logs" / "runtime_processes.jsonl"
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with log_path.open("a", encoding="utf-8") as output:
            output.write(json.dumps(record, sort_keys=True) + "\n")
            output.flush()
    except OSError as log_error:
        print(
            f"Could not write runtime process diagnostic to {log_path}: "
            f"{log_error}",
            file=sys.stderr,
            flush=True,
        )


class ProcessLock:
    def __init__(self, path):
        self.path = Path(path)
        self._file = None

    def acquire(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._file = self.path.open("a+b")
        self._file.seek(0, os.SEEK_END)
        if self._file.tell() == 0:
            self._file.write(b"\0")
            self._file.flush()
        self._file.seek(0)
        try:
            if os.name == "nt":
                msvcrt.locking(self._file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(
                    self._file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB
                )
        except OSError as error:
            self._file.close()
            self._file = None
            if error.errno not in (
                errno.EACCES,
                errno.EAGAIN,
                errno.EDEADLK,
            ):
                raise
            raise ProcessAlreadyRunningError(
                f"Another process holds the runtime lock: {self.path}"
            ) from error
        return self

    def close(self):
        if self._file is None:
            return
        lock_file = self._file
        self._file = None
        try:
            lock_file.seek(0)
            if os.name == "nt":
                msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        finally:
            lock_file.close()

    def __enter__(self):
        return self.acquire()

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
