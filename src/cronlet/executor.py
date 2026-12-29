"""Subprocess task executor with bounded output capture, timeout kill, and retries."""

from __future__ import annotations

import collections
import datetime as dt
import os
import signal
import subprocess
import threading
import time
from typing import Callable, IO

from cronlet.models import TaskConfig, TaskRunResult

OUTPUT_TAIL_CHARS = 1000
MAX_CAPTURED_OUTPUT_CHARS = 65536
_READ_CHUNK_CHARS = 4096
_POLL_INTERVAL_SECONDS = 0.05


def _now_iso() -> str:
    return dt.datetime.now().astimezone().isoformat(timespec="seconds")


class _BoundedTailBuffer:
    """Memory-bounded rolling character buffer that keeps only the most recent tail."""

    def __init__(self, max_chars: int = MAX_CAPTURED_OUTPUT_CHARS) -> None:
        self.max_chars = max(1, max_chars)
        self._chunks: collections.deque[str] = collections.deque()
        self._size = 0
        self.truncated = False

    def append(self, text: str) -> None:
        if not text:
            return
        if len(text) >= self.max_chars:
            self._chunks.clear()
            self._chunks.append(text[-self.max_chars :])
            self._size = self.max_chars
            self.truncated = True
            return

        self._chunks.append(text)
        self._size += len(text)
        while self._size > self.max_chars:
            excess = self._size - self.max_chars
            head = self._chunks[0]
            if len(head) <= excess:
                self._chunks.popleft()
                self._size -= len(head)
            else:
                self._chunks[0] = head[excess:]
                self._size -= excess
            self.truncated = True

    def getvalue(self) -> str:
        return "".join(self._chunks)


def _drain_stream(stream: IO[str] | None, buf: _BoundedTailBuffer) -> None:
    if stream is None:
        return
    try:
        while True:
            chunk = stream.read(_READ_CHUNK_CHARS)
            if not chunk:
                break
            buf.append(chunk)
    except (OSError, ValueError):
        pass
    finally:
        try:
            stream.close()
        except OSError:
            pass


def _terminate_process_tree(proc: subprocess.Popen[str]) -> None:
    """Terminate a subprocess along with any child processes."""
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


def _run_single_attempt(
    task: TaskConfig,
    *,
    stop_event: threading.Event | None = None,
    max_output_chars: int = MAX_CAPTURED_OUTPUT_CHARS,
) -> tuple[str, int | None, str, str]:
    """Execute one attempt of ``task`` with bounded streaming capture and stop support."""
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

    buf = _BoundedTailBuffer(max_chars=max_output_chars)
    reader = threading.Thread(
        target=_drain_stream,
        args=(proc.stdout, buf),
        name=f"cronlet-io-{task.id}",
        daemon=True,
    )
    reader.start()

    deadline = time.monotonic() + task.timeout_seconds
    timed_out = False
    cancelled = False

    while True:
        rc = proc.poll()
        if rc is not None:
            break
        if stop_event is not None and stop_event.is_set():
            cancelled = True
            _terminate_process_tree(proc)
            break
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            timed_out = True
            _terminate_process_tree(proc)
            break
        sleep_step = min(_POLL_INTERVAL_SECONDS, remaining)
        if stop_event is not None:
            if stop_event.wait(sleep_step):
                cancelled = True
                _terminate_process_tree(proc)
                break
        else:
            time.sleep(sleep_step)

    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
        except OSError:
            pass
    reader.join(timeout=2.0)

    output = buf.getvalue()
    if cancelled:
        return (
            "failed",
            proc.returncode,
            output,
            "Command terminated due to scheduler shutdown",
        )
    if timed_out:
        return (
            "timeout",
            proc.returncode,
            output,
            f"Command timed out after {task.timeout_seconds}s",
        )

    rc = proc.returncode
    if rc == 0:
        return "succeeded", 0, output, ""
    return "failed", rc, output, f"Process exited with code {rc}"


def execute_task(
    task: TaskConfig,
    *,
    trigger_slot: str = "",
    stop_event: threading.Event | None = None,
    on_retry: Callable[[TaskConfig, int, int, str, float], None] | None = None,
    max_output_chars: int = MAX_CAPTURED_OUTPUT_CHARS,
) -> TaskRunResult:
    """Run ``task`` with configured timeout, bounded output capture, and retries."""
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
        status, exit_code, output, error = _run_single_attempt(
            task,
            stop_event=stop_event,
            max_output_chars=max_output_chars,
        )
        if status == "succeeded":
            break
        if stop_event is not None and stop_event.is_set():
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
