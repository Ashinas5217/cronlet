"""Lightweight atomic JSON state persistence and cross-process file locks."""

from __future__ import annotations

from contextlib import contextmanager
import datetime as dt
import json
import os
import threading
import time
from pathlib import Path
from typing import Any, Iterator

from cronlet.models import TaskRunResult


def is_pid_alive(pid: int) -> bool:
    """Return True if a process with ``pid`` currently exists on this host."""
    if pid <= 0:
        return False

    if os.name == "nt":
        import ctypes

        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not handle:
            return False
        try:
            exit_code = ctypes.c_ulong()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                return False
            return exit_code.value == STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)

    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _default_state() -> dict[str, Any]:
    return {
        "version": 1,
        "daemon": {
            "pid": None,
            "started_at": None,
            "last_tick_at": None,
            "running_tasks": [],
        },
        "tasks": {},
    }


class FileLock:
    """Cross-process PID-backed lockfile with stale-lock reclamation."""

    def __init__(self, lock_file: Path, *, owner_label: str = "") -> None:
        self.lock_file = lock_file
        self.owner_label = owner_label
        self._acquired = False

    def acquire(self, *, timeout_seconds: float = 0.0, poll_interval: float = 0.02) -> bool:
        """Acquire the lockfile, optionally waiting up to ``timeout_seconds``."""
        self.lock_file.parent.mkdir(parents=True, exist_ok=True)
        deadline = time.monotonic() + max(0.0, timeout_seconds)

        while True:
            try:
                fd = os.open(
                    str(self.lock_file),
                    os.O_CREAT | os.O_EXCL | os.O_WRONLY,
                )
            except FileExistsError:
                if self._reclaim_if_stale():
                    continue
                if time.monotonic() >= deadline:
                    return False
                time.sleep(poll_interval)
                continue

            payload = json.dumps(
                {
                    "pid": os.getpid(),
                    "owner": self.owner_label,
                    "acquired_at": dt.datetime.now().astimezone().isoformat(timespec="seconds"),
                }
            )
            try:
                os.write(fd, payload.encode("utf-8"))
            finally:
                os.close(fd)
            self._acquired = True
            return True

    def _reclaim_if_stale(self) -> bool:
        try:
            raw = self.lock_file.read_text(encoding="utf-8")
            data = json.loads(raw) if raw.strip() else {}
            pid = int(data.get("pid") or 0)
        except (OSError, ValueError):
            # If the lock file was just created by another process and is still being written,
            # avoid reclaiming it immediately if it is younger than 1 second.
            try:
                age = time.time() - self.lock_file.stat().st_mtime
                if age < 1.0:
                    return False
            except OSError:
                return True
            pid = 0

        if pid > 0 and is_pid_alive(pid):
            return False
        try:
            self.lock_file.unlink()
            return True
        except OSError:
            return False

    def release(self) -> None:
        """Release the lockfile if held by this instance."""
        if not self._acquired:
            return
        self._acquired = False
        try:
            self.lock_file.unlink(missing_ok=True)
        except OSError:
            pass


class TaskLock(FileLock):
    """Per-task PID lockfile to prevent overlapping runs across processes."""

    def __init__(self, locks_dir: Path, task_id: str) -> None:
        self.locks_dir = locks_dir
        self.task_id = task_id
        super().__init__(locks_dir / f"{task_id}.lock", owner_label=task_id)


class StateStore:
    """Thread-safe and process-safe atomically persisted JSON state file."""

    def __init__(self, state_file: Path, *, lock_timeout_seconds: float = 5.0) -> None:
        self.state_file = state_file
        self.lock_file = state_file.with_name(f".{state_file.name}.lock")
        self.lock_timeout_seconds = lock_timeout_seconds
        self._lock = threading.Lock()

    @contextmanager
    def _exclusive(self) -> Iterator[None]:
        with self._lock:
            file_lock = FileLock(self.lock_file, owner_label="state")
            acquired = file_lock.acquire(timeout_seconds=self.lock_timeout_seconds)
            if not acquired:
                raise TimeoutError(
                    f"Timed out waiting for state lock: {self.lock_file}"
                )
            try:
                yield
            finally:
                file_lock.release()

    def load(self) -> dict[str, Any]:
        """Load state from disk, returning a fresh default structure if missing/corrupt."""
        with self._lock:
            return self._load_unlocked()

    def _load_unlocked(self) -> dict[str, Any]:
        if not self.state_file.exists():
            return _default_state()
        try:
            raw = json.loads(self.state_file.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                return _default_state()
            state = _default_state()
            if isinstance(raw.get("daemon"), dict):
                state["daemon"].update(raw["daemon"])
            if isinstance(raw.get("tasks"), dict):
                state["tasks"] = dict(raw["tasks"])
            return state
        except (OSError, ValueError):
            return _default_state()

    def save(self, state: dict[str, Any]) -> None:
        """Persist state atomically across both threads and processes."""
        with self._exclusive():
            self._save_unlocked(state)

    def _save_unlocked(self, state: dict[str, Any]) -> None:
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(state, ensure_ascii=False, indent=2)
        tmp_path = self.state_file.with_name(
            f".{self.state_file.name}.{os.getpid()}.{time.time_ns()}.tmp"
        )
        tmp_path.write_text(payload, encoding="utf-8")
        last_err: OSError | None = None
        for _ in range(5):
            try:
                tmp_path.replace(self.state_file)
                return
            except OSError as exc:
                last_err = exc
                time.sleep(0.02)
        tmp_path.unlink(missing_ok=True)
        if last_err is not None:
            raise last_err

    def update_daemon(
        self,
        *,
        pid: int | None,
        started_at: str | None = None,
        last_tick_at: str | None = None,
        running_tasks: list[str] | None = None,
    ) -> None:
        """Atomically update daemon heartbeat and active task list."""
        with self._exclusive():
            state = self._load_unlocked()
            daemon = state["daemon"]
            daemon["pid"] = pid
            if started_at is not None:
                daemon["started_at"] = started_at
            if last_tick_at is not None:
                daemon["last_tick_at"] = last_tick_at
            if running_tasks is not None:
                daemon["running_tasks"] = sorted(running_tasks)
            self._save_unlocked(state)

    def record_task_result(self, result: TaskRunResult) -> str | None:
        """Atomically save the latest task execution record and return the previous status."""
        with self._exclusive():
            state = self._load_unlocked()
            prev_entry = state["tasks"].get(result.task_id)
            prev_status = (
                prev_entry.get("status") if isinstance(prev_entry, dict) else None
            )
            entry = {
                "status": result.status,
                "exit_code": result.exit_code,
                "started_at": result.started_at,
                "finished_at": result.finished_at,
                "duration_seconds": round(result.duration_seconds, 3),
                "attempts": result.attempts,
                "error": result.error,
                "output_tail": result.output_tail,
                "last_trigger_slot": result.trigger_slot
                or (
                    prev_entry.get("last_trigger_slot", "")
                    if isinstance(prev_entry, dict)
                    else ""
                ),
            }
            state["tasks"][result.task_id] = entry
            self._save_unlocked(state)
            return str(prev_status) if prev_status is not None else None
