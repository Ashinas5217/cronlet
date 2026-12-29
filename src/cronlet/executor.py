"""Subprocess task executor with timeout enforcement, process-tree kill, and retries."""

from __future__ import annotations

import datetime as dt
import os
import signal
import subprocess
import threading
import time
from typing import Callable

from cronlet.models import TaskConfig, TaskRunResult

OUTPUT_TAIL_CHARS = 1000


def _now_iso() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


def _terminate_process_tree(proc: subprocess.Popen[str]) -> None:
    """Terminate a timed-out subprocess along with any child processes."""
    if proc.poll() is not None:
        return

    if os.name == "nt":
        try:
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
                check=False,
            )
        except Exception:
            pass
        if proc.poll() is None:
            try:
                proc.kill()
            except OSError:
                pass
        return

    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except Exception:
        try:
            proc.kill()
        except OSError:
            pass


def _run_single_attempt(task: TaskConfig) -> tuple[str, int | None, str, str]:
    """Execute one attempt of ``task`` and return ``(status, exit_code, output, error)``."""
    child_env = os.environ.copy()
    child_env.setdefault("PYTHONUTF8", "1")
    child_env.setdefault("PYTHONIOENCODING", "utf-8")
    child_env.update(task.env)

    cmd: str | list[str]
    if isinstance(task.command, tuple):
        cmd = list(task.command)
    else:
        cmd = task.command

    popen_kwargs: dict[str, object] = {
        "cwd": str(task.cwd) if task.cwd else None,
        "env": child_env,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.STDOUT,
        "text": True,
        "encoding": "utf-8",
        "errors": "replace",
        "shell": task.shell,
    }

    if os.name == "nt":
        popen_kwargs["creationflags"] = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    else:
        popen_kwargs["start_new_session"] = True

    try:
        proc = subprocess.Popen(cmd, **popen_kwargs)  # type: ignore[arg-type]
    except OSError as exc:
        return "failed", -1, "", f"Failed to start command: {exc}"

    try:
        stdout, _ = proc.communicate(timeout=task.timeout_seconds)
        output = stdout or ""
        rc = proc.returncode
        if rc == 0:
            return "succeeded", 0, output, ""
        return "failed", rc, output, f"Process exited with code {rc}"
    except subprocess.TimeoutExpired:
        _terminate_process_tree(proc)
        try:
            stdout, _ = proc.communicate(timeout=5)
            output = stdout or ""
        except Exception:
            output = ""
        return (
            "timeout",
            proc.returncode,
            output,
            f"Command timed out after {task.timeout_seconds}s",
        )


def execute_task(
    task: TaskConfig,
    *,
    trigger_slot: str = "",
    stop_event: threading.Event | None = None,
    on_retry: Callable[[TaskConfig, int, int, str, float], None] | None = None,
) -> TaskRunResult:
    """Run ``task`` with configured timeout and automatic retries."""
    started_at = _now_iso()
    start_mono = time.monotonic()
    max_attempts = 1 + max(0, task.retries)

    status = "failed"
    exit_code: int | None = None
    output = ""
    error = ""
    attempts_done = 0

    for attempt in range(1, max_attempts + 1):
        attempts_done = attempt
        status, exit_code, output, error = _run_single_attempt(task)
        if status == "succeeded":
            break

        if attempt < max_attempts:
            delay = task.retry_delay_seconds * (task.retry_backoff ** (attempt - 1))
            if on_retry is not None:
                on_retry(task, attempt, max_attempts, error, delay)
            if delay > 0:
                if stop_event is not None:
                    if stop_event.wait(delay):
                        error = f"{error} (retry cancelled during shutdown)"
                        break
                else:
                    time.sleep(delay)

    duration = time.monotonic() - start_mono
    finished_at = _now_iso()
    output_tail = output.strip()[-OUTPUT_TAIL_CHARS:] if output else ""

    return TaskRunResult(
        task_id=task.id,
        status=status,  # type: ignore[arg-type]
        exit_code=exit_code,
        started_at=started_at,
        finished_at=finished_at,
        duration_seconds=duration,
        attempts=attempts_done,
        output=output,
        output_tail=output_tail,
        error=error,
        trigger_slot=trigger_slot,
    )
