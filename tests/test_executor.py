"""Tests for subprocess execution, timeout termination, and retry logic."""

from __future__ import annotations

import sys
import threading
import time
from pathlib import Path

from cronlet.executor import execute_task
from cronlet.models import TaskConfig


def test_execute_task_success() -> None:
    task = TaskConfig(
        id="hello-world",
        command=(sys.executable, "-c", "print('hello from test')"),
        interval_seconds=60,
        timeout_seconds=10,
    )
    result = execute_task(task)
    assert result.ok
    assert result.status == "succeeded"
    assert result.exit_code == 0
    assert result.attempts == 1
    assert "hello from test" in result.output


def test_execute_task_retries_until_success(tmp_path: Path) -> None:
    counter_file = tmp_path / "attempts.txt"
    script = (
        "from pathlib import Path; import sys; "
        f"p = Path({str(counter_file)!r}); "
        "n = int(p.read_text()) + 1 if p.exists() else 1; "
        "p.write_text(str(n)); "
        "print(f'attempt={n}'); "
        "sys.exit(0 if n >= 3 else 1)"
    )
    retry_events: list[int] = []
    task = TaskConfig(
        id="flaky-job",
        command=(sys.executable, "-c", script),
        interval_seconds=60,
        timeout_seconds=10,
        retries=2,
        retry_delay_seconds=0.05,
        retry_backoff=1.5,
    )
    result = execute_task(
        task,
        on_retry=lambda _t, attempt, _m, _e, _d: retry_events.append(attempt),
    )
    assert result.ok
    assert result.attempts == 3
    assert retry_events == [1, 2]
    assert "attempt=3" in result.output_tail


def test_execute_task_timeout() -> None:
    task = TaskConfig(
        id="slow-job",
        command=(sys.executable, "-c", "import time; time.sleep(10)"),
        interval_seconds=60,
        timeout_seconds=1,
        retries=0,
    )
    result = execute_task(task)
    assert not result.ok
    assert result.status == "timeout"
    assert "timed out" in result.error.lower()
    assert result.duration_seconds < 6.0


def test_execute_task_missing_executable() -> None:
    task = TaskConfig(
        id="missing-cmd",
        command=("definitely-nonexistent-binary-cronlet-xyz",),
        interval_seconds=60,
        timeout_seconds=5,
    )
    result = execute_task(task)
    assert result.status == "failed"
    assert result.exit_code == -1
    assert "Failed to start command" in result.error


def test_execute_task_bounded_output_buffer() -> None:
    script = "print('A' * 200000); print('TAIL_MARKER_END')"
    task = TaskConfig(
        id="noisy-job",
        command=(sys.executable, "-c", script),
        interval_seconds=60,
        timeout_seconds=15,
    )
    result = execute_task(task, max_output_chars=4096)
    assert result.ok
    assert len(result.output) <= 4096
    assert "TAIL_MARKER_END" in result.output
    assert "TAIL_MARKER_END" in result.output_tail


def test_execute_task_terminated_on_stop_event() -> None:
    stop_event = threading.Event()
    task = TaskConfig(
        id="long-job",
        command=(sys.executable, "-c", "import time; time.sleep(20)"),
        interval_seconds=60,
        timeout_seconds=30,
        retries=2,
        retry_delay_seconds=5.0,
    )
    timer = threading.Timer(0.3, stop_event.set)
    timer.start()
    try:
        start = time.monotonic()
        result = execute_task(task, stop_event=stop_event)
        elapsed = time.monotonic() - start
    finally:
        timer.cancel()

    assert not result.ok
    assert result.attempts == 1
    assert "scheduler shutdown" in result.error.lower()
    assert elapsed < 5.0
