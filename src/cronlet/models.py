"""Core data models for cronlet configuration and execution results."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

TaskStatus = Literal["succeeded", "failed", "timeout", "skipped"]
WebhookFormat = Literal["generic", "slack", "discord", "dingtalk", "wecom", "feishu", "lark"]
AlertEvent = Literal["failure", "timeout", "recovery"]


@dataclass(frozen=True)
class SettingsConfig:
    """Global runtime settings loaded from schedules.yaml."""

    data_dir: Path
    tick_seconds: int = 5
    log_retention_days: int = 14
    default_timeout_seconds: int = 300
    default_retries: int = 0
    default_retry_delay_seconds: float = 5.0
    default_retry_backoff: float = 1.0
    default_allow_overlap: bool = False


@dataclass(frozen=True)
class WebhookConfig:
    """Generic webhook alerting configuration."""

    enabled: bool = False
    url: str = ""
    url_env: str = ""
    format: WebhookFormat = "generic"
    timeout_seconds: int = 10
    on_events: tuple[AlertEvent, ...] = ("failure", "timeout")
    headers: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class TaskConfig:
    """Definition of a single scheduled task."""

    id: str
    command: str | tuple[str, ...]
    description: str = ""
    enabled: bool = True
    cron: str | None = None
    interval_seconds: int | None = None
    interval_raw: str | None = None
    cwd: Path | None = None
    env: dict[str, str] = field(default_factory=dict)
    shell: bool = False
    timeout_seconds: int = 300
    retries: int = 0
    retry_delay_seconds: float = 5.0
    retry_backoff: float = 1.0
    allow_overlap: bool = False
    alert_on_failure: bool = True

    @property
    def schedule_label(self) -> str:
        """Human-readable representation of the task trigger schedule."""
        if self.cron:
            return f"cron({self.cron})"
        if self.interval_raw:
            return f"every {self.interval_raw}"
        if self.interval_seconds is not None:
            return f"every {self.interval_seconds}s"
        return "-"


@dataclass(frozen=True)
class SchedulerConfig:
    """Top-level validated scheduler configuration."""

    version: int
    source_path: Path
    settings: SettingsConfig
    webhook: WebhookConfig
    tasks: tuple[TaskConfig, ...]

    def get_task(self, task_id: str) -> TaskConfig | None:
        """Return the task matching ``task_id``, or ``None`` if not found."""
        for task in self.tasks:
            if task.id == task_id:
                return task
        return None


@dataclass
class TaskRunResult:
    """Outcome of executing a task (including any configured retries)."""

    task_id: str
    status: TaskStatus
    exit_code: int | None
    started_at: str
    finished_at: str
    duration_seconds: float
    attempts: int
    output: str = ""
    output_tail: str = ""
    error: str = ""
    trigger_slot: str = ""

    @property
    def ok(self) -> bool:
        """Return True when the task completed successfully."""
        return self.status == "succeeded"
