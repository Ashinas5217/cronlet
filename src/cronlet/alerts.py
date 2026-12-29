"""Generic HTTP JSON webhook alert dispatcher.

Supports structured JSON payloads as well as ready-to-use formats for
Slack, Discord, DingTalk, WeCom (Enterprise WeChat), and Feishu / Lark.
"""

from __future__ import annotations

import json
import os
import socket
import urllib.error
import urllib.request
from typing import Any

from cronlet.models import AlertEvent, TaskConfig, TaskRunResult, WebhookConfig


def resolve_webhook_url(webhook: WebhookConfig) -> str:
    """Resolve the destination webhook URL (environment variable takes precedence)."""
    if webhook.url_env:
        env_val = os.environ.get(webhook.url_env, "").strip()
        if env_val:
            return env_val
    return webhook.url.strip()


def _format_human_message(
    event: AlertEvent,
    task: TaskConfig,
    result: TaskRunResult,
    hostname: str,
) -> str:
    icon = {"failure": "[FAIL]", "timeout": "[TIMEOUT]", "recovery": "[RECOVERED]"}[event]
    lines = [
        f"{icon} cronlet task '{task.id}' ({event})",
        f"Host: {hostname}",
        f"Status: {result.status} | Exit code: {result.exit_code} | Attempts: {result.attempts} | Duration: {result.duration_seconds:.2f}s",
    ]
    if task.description:
        lines.append(f"Description: {task.description}")
    if result.error:
        lines.append(f"Error: {result.error}")
    if result.output_tail:
        snippet = result.output_tail[-500:]
        lines.append(f"Output tail:\n{snippet}")
    return "\n".join(lines)


def build_webhook_payload(
    webhook: WebhookConfig,
    event: AlertEvent,
    task: TaskConfig,
    result: TaskRunResult,
    *,
    hostname: str | None = None,
) -> dict[str, Any]:
    """Build a JSON-serializable payload matching ``webhook.format``."""
    host = hostname or socket.gethostname()

    if webhook.format == "generic":
        return {
            "source": "cronlet",
            "event": event,
            "task_id": task.id,
            "description": task.description,
            "schedule": task.schedule_label,
            "status": result.status,
            "exit_code": result.exit_code,
            "attempts": result.attempts,
            "duration_seconds": round(result.duration_seconds, 3),
            "started_at": result.started_at,
            "finished_at": result.finished_at,
            "hostname": host,
            "error": result.error,
            "output_tail": result.output_tail,
        }

    message = _format_human_message(event, task, result, host)

    if webhook.format == "slack":
        return {"text": message}
    if webhook.format == "discord":
        return {"content": message}
    if webhook.format in {"dingtalk", "wecom"}:
        return {
            "msgtype": "text",
            "text": {"content": message},
        }
    if webhook.format in {"feishu", "lark"}:
        return {
            "msg_type": "text",
            "content": {"text": message},
        }

    return {"text": message}


def send_webhook_alert(
    webhook: WebhookConfig,
    event: AlertEvent,
    task: TaskConfig,
    result: TaskRunResult,
) -> tuple[bool, str]:
    """Dispatch a webhook notification. Never raises on network errors."""
    if not webhook.enabled:
        return False, "webhook disabled"
    if not task.alert_on_failure and event in {"failure", "timeout"}:
        return False, "task alerts disabled"
    if event not in webhook.on_events:
        return False, f"event '{event}' not subscribed"

    url = resolve_webhook_url(webhook)
    if not url:
        return False, "webhook URL is empty (check url or url_env)"

    payload = build_webhook_payload(webhook, event, task, result)
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")

    headers = {
        "Content-Type": "application/json; charset=utf-8",
        "User-Agent": "cronlet/0.1.0",
    }
    headers.update(webhook.headers)

    req = urllib.request.Request(url, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=webhook.timeout_seconds) as resp:
            status_code = getattr(resp, "status", 200)
            if 200 <= status_code < 300:
                return True, f"HTTP {status_code}"
            return False, f"HTTP {status_code}"
    except urllib.error.HTTPError as exc:
        return False, f"HTTP {exc.code}: {exc.reason}"
    except urllib.error.URLError as exc:
        return False, f"URL error: {exc.reason}"
    except TimeoutError:
        return False, "webhook request timed out"
    except OSError as exc:
        return False, f"OS error: {exc}"
