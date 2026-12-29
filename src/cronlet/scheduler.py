"""Daemon scheduler loop with hot-reload, concurrency guards, and alerting."""

from __future__ import annotations

import datetime as dt
import os
import signal
import threading
import time
from pathlib import Path
from typing import Any

from cronlet.alerts import send_webhook_alert
from cronlet.config import load_config, validate_config_file
from cronlet.cron import CronSchedule
from cronlet.executor import execute_task
from cronlet.logging_utils import StructuredLogger
from cronlet.models import AlertEvent, SchedulerConfig, TaskConfig, TaskRunResult
from cronlet.state import StateStore, TaskLock, is_pid_alive


def _now_local() -> dt.datetime:
    return dt.datetime.now().astimezone()


def _parse_iso(ts: str | None) -> dt.datetime | None:
    if not ts:
        return None
    try:
        return dt.datetime.fromisoformat(ts)
    except ValueError:
        return None


def compute_next_run(
    task: TaskConfig,
    task_state: dict[str, Any] | None,
    now: dt.datetime | None = None,
) -> dt.datetime | None:
    """Compute the next scheduled run time for display in ``cronlet status``."""
    if not task.enabled:
        return None
    current = now or _now_local()
    if task.cron:
        return CronSchedule.parse(task.cron).next_run(current)
    if task.interval_seconds is not None:
        last_started = _parse_iso(
            task_state.get("started_at") if isinstance(task_state, dict) else None
        )
        if last_started is None:
            return current
        target = last_started + dt.timedelta(seconds=task.interval_seconds)
        return target if target > current else current
    return None


def run_task_with_lifecycle(
    config: SchedulerConfig,
    task: TaskConfig,
    state_store: StateStore,
    logger: StructuredLogger,
    *,
    trigger_slot: str = "",
    send_alerts: bool = True,
    stop_event: threading.Event | None = None,
) -> TaskRunResult:
    """Execute a task with lockfile anti-reentrancy, logging, state persistence, and alerts."""
    locks_dir = config.settings.data_dir / "locks"
    lock: TaskLock | None = None

    if not task.allow_overlap:
        lock = TaskLock(locks_dir, task.id)
        if not lock.acquire():
            now_iso = _now_local().isoformat(timespec="seconds")
            logger.log(
                "task_skipped_overlap",
                level="WARNING",
                task_id=task.id,
                reason="another instance is still running",
            )
            return TaskRunResult(
                task_id=task.id,
                status="skipped",
                exit_code=None,
                started_at=now_iso,
                finished_at=now_iso,
                duration_seconds=0.0,
                attempts=0,
                error="Skipped because a previous run is still active",
                trigger_slot=trigger_slot,
            )

    try:
        logger.log(
            "task_started",
            task_id=task.id,
            schedule=task.schedule_label,
            timeout_seconds=task.timeout_seconds,
            retries=task.retries,
        )

        def _on_retry(
            t: TaskConfig, attempt: int, max_attempts: int, err: str, delay: float
        ) -> None:
            logger.log(
                "task_retry",
                level="WARNING",
                task_id=t.id,
                attempt=attempt,
                max_attempts=max_attempts,
                delay_seconds=round(delay, 2),
                error=err,
            )

        result = execute_task(
            task,
            trigger_slot=trigger_slot,
            stop_event=stop_event,
            on_retry=_on_retry,
        )
    finally:
        if lock is not None:
            lock.release()

    prev_status = state_store.record_task_result(result)

    event_name = {
        "succeeded": "task_succeeded",
        "failed": "task_failed",
        "timeout": "task_timeout",
        "skipped": "task_skipped_overlap",
    }[result.status]
    log_level = "INFO" if result.status == "succeeded" else "ERROR"
    logger.log(
        event_name,
        level=log_level,
        task_id=task.id,
        status=result.status,
        exit_code=result.exit_code,
        attempts=result.attempts,
        duration_seconds=round(result.duration_seconds, 3),
        error=result.error or None,
        output_tail=result.output_tail or None,
    )

    if send_alerts and config.webhook.enabled:
        alert_event: AlertEvent | None = None
        if result.status == "failed":
            alert_event = "failure"
        elif result.status == "timeout":
            alert_event = "timeout"
        elif result.status == "succeeded" and prev_status in {"failed", "timeout"}:
            alert_event = "recovery"

        if alert_event is not None and alert_event in config.webhook.on_events:
            if alert_event == "recovery" or task.alert_on_failure:
                ok, detail = send_webhook_alert(
                    config.webhook, alert_event, task, result
                )
                logger.log(
                    "alert_sent" if ok else "alert_failed",
                    level="INFO" if ok else "WARNING",
                    task_id=task.id,
                    alert_event=alert_event,
                    detail=detail,
                )

    return result


class SchedulerDaemon:
    """Foreground daemon that hot-reloads schedules.yaml and dispatches due tasks."""

    def __init__(
        self,
        config_path: str | Path,
        *,
        tick_seconds_override: int | None = None,
        echo_logs: bool = True,
    ) -> None:
        self.config_path = Path(config_path).expanduser().resolve()
        self.config = load_config(self.config_path)
        self._tick_seconds_override = tick_seconds_override
        self.tick_seconds = (
            tick_seconds_override
            if tick_seconds_override is not None
            else self.config.settings.tick_seconds
        )
        self.data_dir = self.config.settings.data_dir
        self.state_store = StateStore(self.data_dir / "state.json")
        self.logger = StructuredLogger(
            self.data_dir / "logs",
            retention_days=self.config.settings.log_retention_days,
            echo=echo_logs,
        )
        self.pid_file = self.data_dir / "daemon.pid"
        self.stop_event = threading.Event()

        self._config_sig: tuple[int, int] | None = self._file_signature()
        self._cron_cache: dict[str, CronSchedule] = {}
        self._last_cron_slot: dict[str, str] = {}
        self._last_interval_trigger: dict[str, float] = {}
        self._last_tick_at: dt.datetime | None = None
        self._running_lock = threading.Lock()
        self._running_tasks: set[str] = set()
        self._active_threads: list[threading.Thread] = []

        self._seed_tracking_from_state()
        self._rebuild_cron_cache()

    def _file_signature(self) -> tuple[int, int] | None:
        try:
            st = self.config_path.stat()
            return (st.st_mtime_ns, st.st_size)
        except OSError:
            return None

    def _seed_tracking_from_state(self) -> None:
        state = self.state_store.load()
        tasks_state = state.get("tasks") or {}
        now_wall = _now_local()
        now_mono = time.monotonic()
        for tid, entry in tasks_state.items():
            if not isinstance(entry, dict):
                continue
            slot = entry.get("last_trigger_slot")
            if isinstance(slot, str) and slot:
                self._last_cron_slot[tid] = slot
            started = _parse_iso(entry.get("started_at"))
            if started is not None:
                elapsed = max(0.0, (now_wall - started).total_seconds())
                self._last_interval_trigger[tid] = now_mono - elapsed

    def _rebuild_cron_cache(self) -> None:
        cache: dict[str, CronSchedule] = {}
        for task in self.config.tasks:
            if task.cron:
                cache[task.id] = CronSchedule.parse(task.cron)
        self._cron_cache = cache

    def _maybe_reload_config(self) -> None:
        sig = self._file_signature()
        if sig is None or sig == self._config_sig:
            return
        self._config_sig = sig
        new_cfg, errors = validate_config_file(self.config_path)
        if errors or new_cfg is None:
            self.logger.log(
                "config_error",
                level="ERROR",
                config_path=str(self.config_path),
                errors=errors,
            )
            return
        self.config = new_cfg
        self.logger.retention_days = new_cfg.settings.log_retention_days
        if self._tick_seconds_override is None:
            self.tick_seconds = new_cfg.settings.tick_seconds
        if new_cfg.settings.data_dir != self.data_dir:
            self.logger.log(
                "config_reload_warning",
                level="WARNING",
                detail="settings.data_dir changed; restart daemon for the new data_dir to take effect",
            )
        self._rebuild_cron_cache()
        self.logger.log(
            "config_reloaded",
            config_path=str(self.config_path),
            task_count=len(new_cfg.tasks),
            tick_seconds=self.tick_seconds,
        )

    def _acquire_daemon_pid(self) -> bool:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        if self.pid_file.exists():
            try:
                old_pid = int(self.pid_file.read_text(encoding="utf-8").strip())
                if old_pid != os.getpid() and is_pid_alive(old_pid):
                    return False
            except (OSError, ValueError):
                pass
        self.pid_file.write_text(str(os.getpid()), encoding="utf-8")
        return True

    def _release_daemon_pid(self) -> None:
        try:
            if (
                self.pid_file.exists()
                and self.pid_file.read_text(encoding="utf-8").strip() == str(os.getpid())
            ):
                self.pid_file.unlink(missing_ok=True)
        except OSError:
            pass

    def _cron_candidate_minutes(self, current: dt.datetime) -> list[dt.datetime]:
        """Return candidate minute slots between the previous tick and ``current`` (bounded)."""
        cur_min = current.replace(second=0, microsecond=0)
        if self._last_tick_at is None:
            return [cur_min]

        prev_min = self._last_tick_at.replace(second=0, microsecond=0)
        if prev_min >= cur_min:
            return [cur_min]

        max_catchup_minutes = min(10, max(2, (self.tick_seconds // 60) + 1))
        earliest = max(prev_min, cur_min - dt.timedelta(minutes=max_catchup_minutes))
        minutes: list[dt.datetime] = []
        cursor = earliest
        while cursor <= cur_min:
            minutes.append(cursor)
            cursor += dt.timedelta(minutes=1)
        return minutes

    def _is_task_due(
        self,
        task: TaskConfig,
        now: dt.datetime,
        now_mono: float,
        cron_candidates: list[dt.datetime],
    ) -> tuple[bool, str]:
        if not task.enabled:
            return False, ""

        if task.cron:
            schedule = self._cron_cache.get(task.id) or CronSchedule.parse(task.cron)
            last_slot = self._last_cron_slot.get(task.id, "")
            # Scan newest-to-oldest so if multiple minutes elapsed, we run at most once
            # for the latest missed slot instead of storm-triggering back-to-back.
            for candidate in reversed(cron_candidates):
                slot = candidate.strftime("%Y-%m-%dT%H:%M")
                if slot <= last_slot:
                    break
                if schedule.matches(candidate):
                    return True, slot
            return False, ""

        if task.interval_seconds is not None:
            last_ts = self._last_interval_trigger.get(task.id)
            if last_ts is None or (now_mono - last_ts) >= task.interval_seconds:
                return True, now.isoformat(timespec="seconds")
            return False, ""

        return False, ""

    def _dispatch_task(self, task: TaskConfig, trigger_slot: str) -> bool:
        with self._running_lock:
            if not task.allow_overlap and task.id in self._running_tasks:
                self.logger.log(
                    "task_skipped_overlap",
                    level="WARNING",
                    task_id=task.id,
                    reason="previous execution still running in daemon",
                )
                return False
            self._running_tasks.add(task.id)

        cfg_snapshot = self.config

        def _worker() -> None:
            try:
                run_task_with_lifecycle(
                    cfg_snapshot,
                    task,
                    self.state_store,
                    self.logger,
                    trigger_slot=trigger_slot,
                    send_alerts=True,
                    stop_event=self.stop_event,
                )
            finally:
                with self._running_lock:
                    self._running_tasks.discard(task.id)

        thread = threading.Thread(
            target=_worker, name=f"cronlet-{task.id}", daemon=True
        )
        thread.start()
        self._active_threads = [t for t in self._active_threads if t.is_alive()]
        self._active_threads.append(thread)
        return True

    def tick(self, now: dt.datetime | None = None) -> list[str]:
        """Run one scheduling tick and return IDs of dispatched tasks."""
        self._maybe_reload_config()
        current = now or _now_local()
        now_mono = time.monotonic()
        cron_candidates = self._cron_candidate_minutes(current)
        dispatched: list[str] = []

        for task in self.config.tasks:
            due, slot = self._is_task_due(task, current, now_mono, cron_candidates)
            if not due:
                continue

            if task.cron:
                self._last_cron_slot[task.id] = slot
            elif task.interval_seconds is not None:
                self._last_interval_trigger[task.id] = now_mono

            if self._dispatch_task(task, slot):
                dispatched.append(task.id)

        self._last_tick_at = current

        with self._running_lock:
            running_snapshot = list(self._running_tasks)

        self.state_store.update_daemon(
            pid=os.getpid(),
            last_tick_at=current.isoformat(timespec="seconds"),
            running_tasks=running_snapshot,
        )
        return dispatched

    def run(self, *, max_ticks: int | None = None) -> int:
        """Start the main scheduler loop until interrupted or ``max_ticks`` reached."""
        if not self._acquire_daemon_pid():
            self.logger.log(
                "scheduler_already_running",
                level="ERROR",
                pid_file=str(self.pid_file),
            )
            return 1

        started_iso = _now_local().isoformat(timespec="seconds")
        self.state_store.update_daemon(
            pid=os.getpid(),
            started_at=started_iso,
            last_tick_at=started_iso,
            running_tasks=[],
        )
        self.logger.log(
            "scheduler_started",
            pid=os.getpid(),
            config_path=str(self.config_path),
            tick_seconds=self.tick_seconds,
            task_count=len(self.config.tasks),
        )

        prev_handlers: dict[int, Any] = {}

        def _handle_signal(signum: int, _frame: Any) -> None:
            self.logger.log("scheduler_signal_received", signal=signum)
            self.stop_event.set()

        if threading.current_thread() is threading.main_thread():
            for sig_name in ("SIGINT", "SIGTERM"):
                sig = getattr(signal, sig_name, None)
                if sig is not None:
                    try:
                        prev_handlers[sig] = signal.getsignal(sig)
                        signal.signal(sig, _handle_signal)
                    except (OSError, ValueError):
                        pass

        ticks = 0
        try:
            while not self.stop_event.is_set():
                self.tick()
                ticks += 1
                if max_ticks is not None and ticks >= max_ticks:
                    break
                self.stop_event.wait(self.tick_seconds)
        finally:
            self.stop_event.set()
            for thread in list(self._active_threads):
                thread.join(timeout=10.0)
            self.state_store.update_daemon(
                pid=None,
                last_tick_at=_now_local().isoformat(timespec="seconds"),
                running_tasks=[],
            )
            self._release_daemon_pid()
            self.logger.log("scheduler_stopped", pid=os.getpid(), ticks=ticks)
            for sig, handler in prev_handlers.items():
                try:
                    signal.signal(sig, handler)
                except (OSError, ValueError):
                    pass

        return 0
