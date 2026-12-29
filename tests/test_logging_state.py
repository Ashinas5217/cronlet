"""Tests for daily JSONL log rotation, state persistence, and task lockfiles."""

from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import sys
from pathlib import Path

from cronlet.logging_utils import StructuredLogger
from cronlet.models import TaskRunResult
from cronlet.state import StateStore, TaskLock


def test_structured_logger_daily_rotation_and_retention(tmp_path: Path) -> None:
    logs_dir = tmp_path / "logs"
    logger = StructuredLogger(logs_dir, retention_days=7, echo=False)

    day1 = dt.datetime(2026, 1, 1, 10, 0, tzinfo=dt.timezone.utc)
    day10 = dt.datetime(2026, 1, 10, 10, 0, tzinfo=dt.timezone.utc)

    logger.log("task_started", task_id="hello-world", now=day1)
    assert (logs_dir / "cronlet-2026-01-01.jsonl").exists()

    # Logging 9 days later should rotate to a new file and prune the >7-day-old file.
    logger.log("task_succeeded", task_id="hello-world", now=day10)
    assert not (logs_dir / "cronlet-2026-01-01.jsonl").exists()
    day10_file = logs_dir / "cronlet-2026-01-10.jsonl"
    assert day10_file.exists()

    record = json.loads(day10_file.read_text(encoding="utf-8").strip())
    assert record["event"] == "task_succeeded"
    assert record["task_id"] == "hello-world"


def test_state_store_roundtrip(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "state.json")
    store.update_daemon(pid=12345, started_at="2026-01-01T00:00:00+00:00", running_tasks=["hello-world"])

    res = TaskRunResult(
        task_id="hello-world",
        status="succeeded",
        exit_code=0,
        started_at="2026-01-01T00:01:00+00:00",
        finished_at="2026-01-01T00:01:01+00:00",
        duration_seconds=1.25,
        attempts=1,
        output_tail="Hello!",
        trigger_slot="2026-01-01T00:01",
    )
    prev = store.record_task_result(res)
    assert prev is None

    loaded = store.load()
    assert loaded["daemon"]["pid"] == 12345
    assert loaded["tasks"]["hello-world"]["status"] == "succeeded"
    assert loaded["tasks"]["hello-world"]["duration_seconds"] == 1.25


def test_task_lock_prevents_overlap_and_reclaims_stale(tmp_path: Path) -> None:
    locks_dir = tmp_path / "locks"
    lock1 = TaskLock(locks_dir, "daily-backup")
    lock2 = TaskLock(locks_dir, "daily-backup")

    assert lock1.acquire() is True
    # Current process PID is alive, so a second acquire must fail.
    assert lock2.acquire() is False
    lock1.release()
    assert lock2.acquire() is True
    lock2.release()

    # Simulate a stale lock left behind by a dead PID.
    stale_file = locks_dir / "daily-backup.lock"
    stale_file.write_text(json.dumps({"pid": 99999999, "task_id": "daily-backup"}), encoding="utf-8")
    lock3 = TaskLock(locks_dir, "daily-backup")
    assert lock3.acquire() is True
    lock3.release()


def test_state_store_cross_process_safety(tmp_path: Path) -> None:
    state_file = tmp_path / "state.json"
    src_dir = Path(__file__).resolve().parents[1] / "src"
    env = os.environ.copy()
    env["PYTHONPATH"] = str(src_dir)

    worker_code = "\n".join(
        [
            "import sys",
            "from pathlib import Path",
            "from cronlet.models import TaskRunResult",
            "from cronlet.state import StateStore",
            "store = StateStore(Path(sys.argv[1]))",
            "tid = sys.argv[2]",
            "for i in range(15):",
            "    store.record_task_result(",
            "        TaskRunResult(",
            "            task_id=tid,",
            "            status='succeeded',",
            "            exit_code=0,",
            "            started_at='2026-01-01T00:00:00+00:00',",
            "            finished_at='2026-01-01T00:00:01+00:00',",
            "            duration_seconds=0.1,",
            "            attempts=i + 1,",
            "        )",
            "    )",
        ]
    )
    p1 = subprocess.Popen(
        [sys.executable, "-c", worker_code, str(state_file), "worker-a"], env=env
    )
    p2 = subprocess.Popen(
        [sys.executable, "-c", worker_code, str(state_file), "worker-b"], env=env
    )
    assert p1.wait(timeout=15) == 0
    assert p2.wait(timeout=15) == 0

    data = StateStore(state_file).load()
    assert data["tasks"]["worker-a"]["attempts"] == 15
    assert data["tasks"]["worker-b"]["attempts"] == 15
