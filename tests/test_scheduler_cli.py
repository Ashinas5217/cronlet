"""End-to-end tests for the scheduler daemon and CLI subcommands."""

from __future__ import annotations

import datetime as dt
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import pytest

from cronlet.cli import main as cli_main
from cronlet.scheduler import SchedulerDaemon


def _write_config(path: Path, webhook_url: str = "") -> Path:
    python_exe = sys.executable.replace("\\", "\\\\")
    webhook_enabled = "true" if webhook_url else "false"
    path.write_text(
        f"""
version: 1
settings:
  data_dir: .cronlet
  tick_seconds: 1
  log_retention_days: 7
alerts:
  webhook:
    enabled: {webhook_enabled}
    url: "{webhook_url}"
    format: generic
    on_events: [failure, timeout, recovery]
tasks:
  - id: hello-world
    description: "Greeting task"
    enabled: true
    interval: 1m
    command: ["{python_exe}", "-c", "print('hello-ok')"]
    timeout_seconds: 10
  - id: failing-task
    description: "Always fails"
    enabled: false
    cron: "0 3 * * *"
    command: ["{python_exe}", "-c", "import sys; print('boom'); sys.exit(2)"]
    timeout_seconds: 10
    retries: 1
    retry_delay_seconds: 0.05
""",
        encoding="utf-8",
    )
    return path


def test_cli_validate_once_and_status(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg_path = _write_config(tmp_path / "schedules.yaml")

    rc_val = cli_main(["validate", "-c", str(cfg_path)])
    assert rc_val == 0
    out_val = capsys.readouterr().out
    assert "OK:" in out_val
    assert "hello-world" in out_val

    rc_once = cli_main(["once", "hello-world", "-c", str(cfg_path)])
    assert rc_once == 0
    out_once = capsys.readouterr().out
    assert "hello-ok" in out_once
    assert "[SUCCEEDED]" in out_once

    rc_status = cli_main(["status", "-c", str(cfg_path), "--json"])
    assert rc_status == 0
    payload = json.loads(capsys.readouterr().out)
    hello = next(t for t in payload["tasks"] if t["id"] == "hello-world")
    assert hello["status"] == "succeeded"
    assert hello["exit_code"] == 0
    assert hello["duration_seconds"] >= 0.0


def test_cli_once_failure_sends_webhook_and_recovery(tmp_path: Path) -> None:
    events: list[dict[str, Any]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            events.append(json.loads(self.rfile.read(length).decode("utf-8")))
            self.send_response(200)
            self.end_headers()

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    server = HTTPServer(("127.0.0.1", 0), Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        cfg_path = _write_config(
            tmp_path / "schedules.yaml",
            webhook_url=f"http://127.0.0.1:{port}/hook",
        )
        rc_fail = cli_main(["once", "failing-task", "-c", str(cfg_path)])
        assert rc_fail == 1
        assert len(events) == 1
        assert events[0]["event"] == "failure"
        assert events[0]["attempts"] == 2

        # Fix the task command and run again -> should trigger recovery alert.
        updated = cfg_path.read_text(encoding="utf-8").replace("sys.exit(2)", "sys.exit(0)")
        cfg_path.write_text(updated, encoding="utf-8")

        rc_ok = cli_main(["once", "failing-task", "-c", str(cfg_path)])
        assert rc_ok == 0
        assert len(events) == 2
        assert events[1]["event"] == "recovery"
    finally:
        server.shutdown()
        server.server_close()


def test_scheduler_daemon_runs_and_prevents_overlap(tmp_path: Path) -> None:
    python_exe = sys.executable.replace("\\", "\\\\")
    cfg_path = tmp_path / "schedules.yaml"
    cfg_path.write_text(
        f"""
version: 1
settings:
  data_dir: .cronlet
  tick_seconds: 1
tasks:
  - id: slow-interval
    enabled: true
    interval: 1s
    command: ["{python_exe}", "-c", "import time; time.sleep(2.5); print('done')"]
    timeout_seconds: 10
    allow_overlap: false
""",
        encoding="utf-8",
    )

    daemon = SchedulerDaemon(cfg_path, tick_seconds_override=1, echo_logs=False)
    dispatched1 = daemon.tick()
    assert dispatched1 == ["slow-interval"]

    # Immediate second tick after >1s while first run is still active must skip overlap.
    time.sleep(1.1)
    dispatched2 = daemon.tick()
    assert dispatched2 == []

    # Wait for active run to finish cleanly.
    for t in list(daemon._active_threads):
        t.join(timeout=5.0)

    state = daemon.state_store.load()
    assert state["tasks"]["slow-interval"]["status"] == "succeeded"

    # Also test `cronlet run --max-ticks 1` through CLI
    rc_run = cli_main(["run", "-c", str(cfg_path), "--max-ticks", "1", "--quiet"])
    assert rc_run == 0


def test_scheduler_hot_reload_syncs_tick_seconds(tmp_path: Path) -> None:
    cfg_path = _write_config(tmp_path / "schedules.yaml")
    daemon = SchedulerDaemon(cfg_path, echo_logs=False)
    assert daemon.tick_seconds == 1

    updated = cfg_path.read_text(encoding="utf-8").replace(
        "tick_seconds: 1", "tick_seconds: 15"
    )
    cfg_path.write_text(updated, encoding="utf-8")
    st = cfg_path.stat()
    os.utime(cfg_path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))

    daemon.tick()
    assert daemon.tick_seconds == 15
    for t in list(daemon._active_threads):
        t.join(timeout=5.0)


def test_scheduler_cron_catchup_window_and_cap(tmp_path: Path) -> None:
    python_exe = sys.executable.replace("\\", "\\\\")
    cfg_path = tmp_path / "schedules.yaml"
    cfg_path.write_text(
        f"""
version: 1
settings:
  data_dir: .cronlet
  tick_seconds: 90
tasks:
  - id: morning-job
    enabled: true
    cron: "1 9 * * *"
    command: ["{python_exe}", "-c", "print('morning')"]
    timeout_seconds: 10
  - id: midmorning-job
    enabled: true
    cron: "15 10 * * *"
    command: ["{python_exe}", "-c", "print('midmorning')"]
    timeout_seconds: 10
""",
        encoding="utf-8",
    )

    daemon = SchedulerDaemon(cfg_path, echo_logs=False)
    tz = dt.timezone.utc

    # Tick 1 at 09:00:50 -> nothing due yet
    assert daemon.tick(now=dt.datetime(2026, 1, 5, 9, 0, 50, tzinfo=tz)) == []

    # Tick 2 at 09:02:20 (skipped minute 09:01 because tick_seconds=90) -> must catch up 09:01
    dispatched = daemon.tick(now=dt.datetime(2026, 1, 5, 9, 2, 20, tzinfo=tz))
    assert dispatched == ["morning-job"]
    for t in list(daemon._active_threads):
        t.join(timeout=5.0)

    # Tick 3 at 09:03:50 -> must not re-fire 09:01
    assert daemon.tick(now=dt.datetime(2026, 1, 5, 9, 3, 50, tzinfo=tz)) == []

    # Simulate a 3-hour sleep jump to 12:30 -> 10:15 is outside bounded catch-up window (no storm)
    assert daemon.tick(now=dt.datetime(2026, 1, 5, 12, 30, 0, tzinfo=tz)) == []
