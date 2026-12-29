"""YAML configuration loader and schema validator for schedules.yaml."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

from cronlet.cron import CronSchedule, ScheduleParseError, parse_interval
from cronlet.models import (
    AlertEvent,
    SchedulerConfig,
    SettingsConfig,
    TaskConfig,
    WebhookConfig,
    WebhookFormat,
)

TASK_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
VALID_WEBHOOK_FORMATS: frozenset[str] = frozenset(
    {"generic", "slack", "discord", "dingtalk", "wecom", "feishu", "lark"}
)
VALID_ALERT_EVENTS: frozenset[str] = frozenset({"failure", "timeout", "recovery"})


class ConfigError(ValueError):
    """Raised when schedules.yaml contains invalid configuration."""

    def __init__(self, errors: list[str]) -> None:
        self.errors = errors
        summary = "\n".join(f"  - {err}" for err in errors)
        super().__init__(f"Configuration validation failed:\n{summary}")


def _resolve_path(base_dir: Path, raw_path: str) -> Path:
    path = Path(raw_path).expanduser()
    if not path.is_absolute():
        path = (base_dir / path).resolve()
    return path


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def validate_config_file(config_path: str | Path) -> tuple[SchedulerConfig | None, list[str]]:
    """Load and validate ``schedules.yaml``.

    Returns ``(config, [])`` when valid, or ``(None, errors)`` with all detected issues.
    """
    path = Path(config_path).expanduser().resolve()
    if not path.exists():
        return None, [f"Config file not found: {path}"]
    if not path.is_file():
        return None, [f"Config path is not a file: {path}"]

    try:
        raw_text = path.read_text(encoding="utf-8")
        data = yaml.safe_load(raw_text)
    except OSError as exc:
        return None, [f"Could not read config file: {exc}"]
    except yaml.YAMLError as exc:
        return None, [f"Invalid YAML syntax: {exc}"]

    if not isinstance(data, dict):
        return None, ["Root of schedules.yaml must be a YAML mapping"]

    errors: list[str] = []
    base_dir = path.parent

    # Version check
    version = data.get("version", 1)
    if not _is_int(version) or version != 1:
        errors.append(f"'version' must be 1, got {version!r}")

    # Settings section
    raw_settings = data.get("settings") or {}
    if not isinstance(raw_settings, dict):
        errors.append("'settings' must be a mapping")
        raw_settings = {}

    data_dir_raw = raw_settings.get("data_dir", ".cronlet")
    if not isinstance(data_dir_raw, str) or not data_dir_raw.strip():
        errors.append("'settings.data_dir' must be a non-empty path string")
        data_dir = base_dir / ".cronlet"
    else:
        data_dir = _resolve_path(base_dir, data_dir_raw.strip())

    tick_seconds = raw_settings.get("tick_seconds", 5)
    if not _is_int(tick_seconds) or not (1 <= tick_seconds <= 3600):
        errors.append("'settings.tick_seconds' must be an integer between 1 and 3600")
        tick_seconds = 5

    log_retention_days = raw_settings.get("log_retention_days", 14)
    if not _is_int(log_retention_days) or log_retention_days < 1:
        errors.append("'settings.log_retention_days' must be an integer >= 1")
        log_retention_days = 14

    default_timeout = raw_settings.get("default_timeout_seconds", 300)
    if not _is_int(default_timeout) or default_timeout < 1:
        errors.append("'settings.default_timeout_seconds' must be an integer >= 1")
        default_timeout = 300

    default_retries = raw_settings.get("default_retries", 0)
    if not _is_int(default_retries) or default_retries < 0:
        errors.append("'settings.default_retries' must be an integer >= 0")
        default_retries = 0

    default_retry_delay = raw_settings.get("default_retry_delay_seconds", 5.0)
    if not _is_number(default_retry_delay) or default_retry_delay < 0:
        errors.append("'settings.default_retry_delay_seconds' must be a number >= 0")
        default_retry_delay = 5.0

    default_retry_backoff = raw_settings.get("default_retry_backoff", 1.0)
    if not _is_number(default_retry_backoff) or default_retry_backoff < 1.0:
        errors.append("'settings.default_retry_backoff' must be a number >= 1.0")
        default_retry_backoff = 1.0

    default_allow_overlap = raw_settings.get("default_allow_overlap", False)
    if not isinstance(default_allow_overlap, bool):
        errors.append("'settings.default_allow_overlap' must be a boolean")
        default_allow_overlap = False

    settings = SettingsConfig(
        data_dir=data_dir,
        tick_seconds=tick_seconds,
        log_retention_days=log_retention_days,
        default_timeout_seconds=default_timeout,
        default_retries=default_retries,
        default_retry_delay_seconds=float(default_retry_delay),
        default_retry_backoff=float(default_retry_backoff),
        default_allow_overlap=default_allow_overlap,
    )

    # Alerts / webhook section
    raw_alerts = data.get("alerts") or {}
    if not isinstance(raw_alerts, dict):
        errors.append("'alerts' must be a mapping")
        raw_alerts = {}

    raw_webhook = raw_alerts.get("webhook") or {}
    if not isinstance(raw_webhook, dict):
        errors.append("'alerts.webhook' must be a mapping")
        raw_webhook = {}

    wh_enabled = raw_webhook.get("enabled", False)
    if not isinstance(wh_enabled, bool):
        errors.append("'alerts.webhook.enabled' must be a boolean")
        wh_enabled = False

    wh_url = raw_webhook.get("url", "")
    if wh_url is None:
        wh_url = ""
    if not isinstance(wh_url, str):
        errors.append("'alerts.webhook.url' must be a string")
        wh_url = ""
    elif wh_url.strip() and not (
        wh_url.startswith("http://") or wh_url.startswith("https://")
    ):
        errors.append("'alerts.webhook.url' must start with http:// or https://")

    wh_url_env = raw_webhook.get("url_env", "")
    if wh_url_env is None:
        wh_url_env = ""
    if not isinstance(wh_url_env, str):
        errors.append("'alerts.webhook.url_env' must be a string")
        wh_url_env = ""

    if wh_enabled and not wh_url.strip() and not wh_url_env.strip():
        errors.append(
            "'alerts.webhook' is enabled but neither 'url' nor 'url_env' is configured"
        )

    wh_format_raw = str(raw_webhook.get("format", "generic")).strip().lower()
    if wh_format_raw not in VALID_WEBHOOK_FORMATS:
        errors.append(
            f"'alerts.webhook.format' must be one of {sorted(VALID_WEBHOOK_FORMATS)}, got {wh_format_raw!r}"
        )
        wh_format: WebhookFormat = "generic"
    else:
        wh_format = wh_format_raw  # type: ignore[assignment]

    wh_timeout = raw_webhook.get("timeout_seconds", 10)
    if not _is_int(wh_timeout) or wh_timeout < 1:
        errors.append("'alerts.webhook.timeout_seconds' must be an integer >= 1")
        wh_timeout = 10

    raw_events = raw_webhook.get("on_events", ["failure", "timeout"])
    events: list[AlertEvent] = []
    if not isinstance(raw_events, list) or not raw_events:
        errors.append("'alerts.webhook.on_events' must be a non-empty list")
    else:
        for ev in raw_events:
            ev_str = str(ev).strip().lower()
            if ev_str not in VALID_ALERT_EVENTS:
                errors.append(
                    f"Invalid event {ev!r} in 'alerts.webhook.on_events' (allowed: {sorted(VALID_ALERT_EVENTS)})"
                )
            elif ev_str not in events:
                events.append(ev_str)  # type: ignore[arg-type]

    raw_headers = raw_webhook.get("headers") or {}
    headers: dict[str, str] = {}
    if not isinstance(raw_headers, dict):
        errors.append("'alerts.webhook.headers' must be a mapping")
    else:
        for k, v in raw_headers.items():
            if not isinstance(k, str) or not isinstance(v, (str, int, float)):
                errors.append("'alerts.webhook.headers' keys must be strings with scalar values")
            else:
                headers[k] = str(v)

    webhook = WebhookConfig(
        enabled=wh_enabled,
        url=wh_url.strip(),
        url_env=wh_url_env.strip(),
        format=wh_format,
        timeout_seconds=wh_timeout,
        on_events=tuple(events) if events else ("failure", "timeout"),
        headers=headers,
    )

    # Tasks section
    raw_tasks = data.get("tasks")
    if not isinstance(raw_tasks, list) or len(raw_tasks) == 0:
        errors.append("'tasks' must be a non-empty list of task definitions")
        raw_tasks = []

    seen_ids: set[str] = set()
    parsed_tasks: list[TaskConfig] = []

    for idx, item in enumerate(raw_tasks):
        prefix = f"tasks[{idx}]"
        if not isinstance(item, dict):
            errors.append(f"{prefix} must be a mapping")
            continue

        raw_id = item.get("id")
        if not isinstance(raw_id, str) or not TASK_ID_RE.match(raw_id.strip()):
            errors.append(
                f"{prefix}.id must be 1-64 chars matching [A-Za-z0-9._-] starting with alphanumeric, got {raw_id!r}"
            )
            tid = f"__invalid_{idx}"
        else:
            tid = raw_id.strip()
            prefix = f"task '{tid}'"
            if tid in seen_ids:
                errors.append(f"Duplicate task id: '{tid}'")
            seen_ids.add(tid)

        description = item.get("description", "")
        if description is None:
            description = ""
        if not isinstance(description, str):
            errors.append(f"{prefix}.description must be a string")
            description = ""

        enabled = item.get("enabled", True)
        if not isinstance(enabled, bool):
            errors.append(f"{prefix}.enabled must be a boolean")
            enabled = True

        # Trigger: exactly one of cron or interval
        has_cron = item.get("cron") is not None
        has_interval = item.get("interval") is not None
        cron_expr: str | None = None
        interval_seconds: int | None = None
        interval_raw: str | None = None

        if has_cron and has_interval:
            errors.append(f"{prefix} must specify either 'cron' or 'interval', not both")
        elif not has_cron and not has_interval:
            errors.append(f"{prefix} must specify either 'cron' or 'interval'")
        elif has_cron:
            if not isinstance(item["cron"], str):
                errors.append(f"{prefix}.cron must be a string")
            else:
                try:
                    CronSchedule.parse(item["cron"])
                    cron_expr = item["cron"].strip()
                except ScheduleParseError as exc:
                    errors.append(f"{prefix}.cron invalid: {exc}")
        else:
            try:
                interval_seconds = parse_interval(item["interval"])
                interval_raw = str(item["interval"]).strip()
            except ScheduleParseError as exc:
                errors.append(f"{prefix}.interval invalid: {exc}")

        # Command
        raw_cmd = item.get("command")
        command: str | tuple[str, ...] = ""
        inferred_shell = False
        if isinstance(raw_cmd, str):
            if not raw_cmd.strip():
                errors.append(f"{prefix}.command string cannot be empty")
            else:
                command = raw_cmd
                inferred_shell = True
        elif isinstance(raw_cmd, list) and len(raw_cmd) > 0:
            if not all(isinstance(arg, (str, int, float)) for arg in raw_cmd):
                errors.append(f"{prefix}.command list items must be strings or scalars")
            else:
                command = tuple(str(arg) for arg in raw_cmd)
                inferred_shell = False
        else:
            errors.append(
                f"{prefix}.command must be a non-empty string or list of arguments"
            )

        shell_opt = item.get("shell")
        if shell_opt is None:
            shell_flag = inferred_shell
        elif isinstance(shell_opt, bool):
            shell_flag = shell_opt
        else:
            errors.append(f"{prefix}.shell must be a boolean")
            shell_flag = inferred_shell

        # Working directory
        raw_cwd = item.get("cwd")
        cwd_path: Path | None = None
        if raw_cwd is not None:
            if not isinstance(raw_cwd, str) or not raw_cwd.strip():
                errors.append(f"{prefix}.cwd must be a non-empty path string")
            else:
                cwd_path = _resolve_path(base_dir, raw_cwd.strip())

        # Extra environment variables
        raw_env = item.get("env") or {}
        env_map: dict[str, str] = {}
        if not isinstance(raw_env, dict):
            errors.append(f"{prefix}.env must be a mapping")
        else:
            for k, v in raw_env.items():
                if not isinstance(k, str) or not k.strip():
                    errors.append(f"{prefix}.env keys must be non-empty strings")
                elif v is None or isinstance(v, (dict, list)):
                    errors.append(f"{prefix}.env['{k}'] must be a scalar value")
                else:
                    env_map[k] = str(v)

        timeout_sec = item.get("timeout_seconds", settings.default_timeout_seconds)
        if not _is_int(timeout_sec) or timeout_sec < 1:
            errors.append(f"{prefix}.timeout_seconds must be an integer >= 1")
            timeout_sec = settings.default_timeout_seconds

        retries = item.get("retries", settings.default_retries)
        if not _is_int(retries) or retries < 0:
            errors.append(f"{prefix}.retries must be an integer >= 0")
            retries = settings.default_retries

        retry_delay = item.get("retry_delay_seconds", settings.default_retry_delay_seconds)
        if not _is_number(retry_delay) or retry_delay < 0:
            errors.append(f"{prefix}.retry_delay_seconds must be a number >= 0")
            retry_delay = settings.default_retry_delay_seconds

        retry_backoff = item.get("retry_backoff", settings.default_retry_backoff)
        if not _is_number(retry_backoff) or retry_backoff < 1.0:
            errors.append(f"{prefix}.retry_backoff must be a number >= 1.0")
            retry_backoff = settings.default_retry_backoff

        allow_overlap = item.get("allow_overlap", settings.default_allow_overlap)
        if not isinstance(allow_overlap, bool):
            errors.append(f"{prefix}.allow_overlap must be a boolean")
            allow_overlap = settings.default_allow_overlap

        alert_on_failure = item.get("alert_on_failure", True)
        if not isinstance(alert_on_failure, bool):
            errors.append(f"{prefix}.alert_on_failure must be a boolean")
            alert_on_failure = True

        parsed_tasks.append(
            TaskConfig(
                id=tid,
                command=command,
                description=description.strip(),
                enabled=enabled,
                cron=cron_expr,
                interval_seconds=interval_seconds,
                interval_raw=interval_raw,
                cwd=cwd_path,
                env=env_map,
                shell=shell_flag,
                timeout_seconds=timeout_sec,
                retries=retries,
                retry_delay_seconds=float(retry_delay),
                retry_backoff=float(retry_backoff),
                allow_overlap=allow_overlap,
                alert_on_failure=alert_on_failure,
            )
        )

    if errors:
        return None, errors

    return (
        SchedulerConfig(
            version=1,
            source_path=path,
            settings=settings,
            webhook=webhook,
            tasks=tuple(parsed_tasks),
        ),
        [],
    )


def load_config(config_path: str | Path) -> SchedulerConfig:
    """Load ``schedules.yaml`` or raise :class:`ConfigError` on validation failure."""
    cfg, errors = validate_config_file(config_path)
    if errors or cfg is None:
        raise ConfigError(errors)
    return cfg
