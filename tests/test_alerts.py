"""Tests for webhook payload formatting and HTTP delivery."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import pytest

from cronlet.alerts import build_webhook_payload, send_webhook_alert
from cronlet.models import TaskConfig, TaskRunResult, WebhookConfig


def _sample_task_and_result() -> tuple[TaskConfig, TaskRunResult]:
    task = TaskConfig(
        id="disk-check",
        description="Verify free disk space",
        command=("python", "-c", "exit(1)"),
        cron="*/30 * * * *",
    )
    result = TaskRunResult(
        task_id="disk-check",
        status="failed",
        exit_code=1,
        started_at="2026-01-01T08:00:00+00:00",
        finished_at="2026-01-01T08:00:02+00:00",
        duration_seconds=2.0,
        attempts=2,
        error="Process exited with code 1",
        output_tail="Free disk: 2.1%",
    )
    return task, result


@pytest.mark.parametrize(
    ("fmt", "expected_key"),
    [
        ("generic", "task_id"),
        ("slack", "text"),
        ("discord", "content"),
        ("dingtalk", "msgtype"),
        ("wecom", "msgtype"),
        ("feishu", "msg_type"),
        ("lark", "msg_type"),
    ],
)
def test_build_webhook_payload_formats(fmt: str, expected_key: str) -> None:
    task, result = _sample_task_and_result()
    wh = WebhookConfig(enabled=True, url="https://hooks.example.com/test", format=fmt)  # type: ignore[arg-type]
    payload = build_webhook_payload(wh, "failure", task, result, hostname="test-host")
    assert expected_key in payload
    if fmt == "generic":
        assert payload["task_id"] == "disk-check"
        assert payload["event"] == "failure"
        assert payload["hostname"] == "test-host"
    if fmt in {"feishu", "lark"}:
        assert payload["msg_type"] == "text"
        assert "disk-check" in payload["content"]["text"]


def test_send_webhook_alert_real_http_server(monkeypatch: pytest.MonkeyPatch) -> None:
    received: list[dict[str, Any]] = []
    received_headers: dict[str, str] = {}

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            received.append(json.loads(raw.decode("utf-8")))
            received_headers["X-Test-Header"] = self.headers.get("X-Test-Header", "")
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"ok": true}')

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    server = HTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        monkeypatch.setenv("TEST_CRONLET_HOOK", f"http://127.0.0.1:{port}/notify")
        task, result = _sample_task_and_result()
        wh = WebhookConfig(
            enabled=True,
            url_env="TEST_CRONLET_HOOK",
            format="generic",
            headers={"X-Test-Header": "cronlet-check"},
        )
        ok, detail = send_webhook_alert(wh, "failure", task, result)
        assert ok, detail
        assert len(received) == 1
        assert received[0]["task_id"] == "disk-check"
        assert received[0]["status"] == "failed"
        assert received_headers["X-Test-Header"] == "cronlet-check"
    finally:
        server.shutdown()
        server.server_close()
