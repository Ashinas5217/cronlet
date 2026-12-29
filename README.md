# cronlet

A lightweight, local YAML-driven task scheduler CLI written in Python.

Define all your recurring cron jobs and interval checks in a single `schedules.yaml` file—no database, no web server, no admin privileges required.

## Features

- **Single-file YAML scheduling**: Support both standard 5-field POSIX `cron` expressions (plus `@hourly`, `@daily`, `@weekly`, `@monthly`) and human-readable `interval` loops (`30s`, `5m`, `2h`, `1d`).
- **Hot-reloading daemon**: Edit `schedules.yaml` while `cronlet run` is active; valid task and `tick_seconds` changes take effect on the next tick, while invalid edits are safely logged without stopping the daemon.
- **Bounded cron catch-up & anti-reentrancy**: Catches missed cron minutes across slow ticks (`tick_seconds >= 60` or brief stalls) within a bounded window without storming after sleep, terminates entire process trees on timeout or daemon shutdown, and prevents overlapping runs via in-memory tracking + PID lockfiles.
- **Memory-safe output capture**: Streams subprocess stdout/stderr into a bounded 64 KiB rolling tail buffer so verbose or runaway jobs never exhaust scheduler memory.
- **Automatic retries & webhook alerts**: Retries failed or timed-out tasks with configurable backoff, then dispatches JSON webhook alerts compatible with generic endpoints, Slack, Discord, DingTalk, WeCom, and Feishu / Lark (with optional recovery notifications).
- **Minimal local storage**: Writes daily-rotated structured JSON Lines logs (`.cronlet/logs/cronlet-YYYY-MM-DD.jsonl`) with automatic retention cleanup and a process-locked atomic JSON state file (`.cronlet/state.json`).
- **Minimal dependencies**: Pure Python 3.10+ standard library + `PyYAML`. Works on Windows, macOS, and Linux.

## Quickstart

### 1. Install

```bash
pip install .
```

For local development with tests:

```bash
pip install -e ".[dev]"
pytest
```

### 2. Create a schedule file

Copy the example configuration:

```bash
cp examples/schedules.example.yaml schedules.yaml
```

### 3. Validate, test, and run

```bash
# Validate schedules.yaml syntax, cron/interval expressions, and alert config
cronlet validate -c schedules.yaml

# Run a single task immediately
cronlet once hello-world -c schedules.yaml

# Inspect daemon state and latest task results
cronlet status -c schedules.yaml

# Start the foreground scheduler daemon (Ctrl+C to stop gracefully)
cronlet run -c schedules.yaml
```

You can also set `CRONLET_CONFIG=/path/to/schedules.yaml` to omit `-c` on every command, or run via `python -m cronlet`.

## Example `schedules.yaml`

```yaml
version: 1

settings:
  data_dir: .cronlet
  tick_seconds: 5
  log_retention_days: 14
  default_timeout_seconds: 300
  default_retries: 0
  default_retry_delay_seconds: 5
  default_retry_backoff: 1.0
  default_allow_overlap: false

alerts:
  webhook:
    enabled: false
    url_env: CRONLET_WEBHOOK_URL   # Recommended over hardcoding a URL
    format: generic                # generic | slack | discord | dingtalk | wecom | feishu | lark
    timeout_seconds: 10
    on_events: [failure, timeout, recovery]

tasks:
  - id: hello-world
    description: "Print a simple heartbeat message every 5 minutes"
    enabled: true
    interval: 5m
    command: ["python", "-c", "print('Hello from cronlet!')"]
    timeout_seconds: 15

  - id: disk-check
    description: "Check free disk space every 30 minutes"
    enabled: true
    cron: "*/30 * * * *"
    command:
      - python
      - -c
      - "import shutil, sys; u = shutil.disk_usage('.'); pct = u.free / u.total * 100; print(f'Free disk: {pct:.1f}%'); sys.exit(0 if pct >= 5.0 else 1)"
    timeout_seconds: 30
    retries: 2
    retry_delay_seconds: 5
    retry_backoff: 2.0

  - id: daily-backup
    description: "Run a nightly backup script at 02:30 AM"
    enabled: false
    cron: "30 2 * * *"
    command: "python scripts/backup.py --target ./backups"
    timeout_seconds: 600
    retries: 1
```

## CLI Reference

| Command | Description |
| --- | --- |
| `cronlet validate [-c FILE]` | Validate YAML schema, cron/interval schedules, and webhook settings. Exits `0` if valid, `1` otherwise. |
| `cronlet run [-c FILE] [--tick-seconds N] [--max-ticks N] [-q]` | Start the scheduler daemon loop with hot-reload and graceful shutdown (`SIGINT`/`SIGTERM`). |
| `cronlet once <task_id> [-c FILE] [--no-alert]` | Execute one task immediately, update `state.json` and daily JSONL logs, and exit with `0` on success or `1` on failure. |
| `cronlet status [-c FILE] [--json]` | Show daemon liveness and each task's schedule, latest status, exit code, duration, last run, and next run time. |

## Webhook Alerts

Set `alerts.webhook.enabled: true` and expose your endpoint via `CRONLET_WEBHOOK_URL` (or `alerts.webhook.url`).

When `format: generic` is selected, `cronlet` posts a JSON document:

```json
{
  "source": "cronlet",
  "event": "failure",
  "task_id": "disk-check",
  "description": "Check free disk space every 30 minutes",
  "schedule": "cron(*/30 * * * *)",
  "status": "failed",
  "exit_code": 1,
  "attempts": 3,
  "duration_seconds": 15.124,
  "started_at": "2026-01-01T08:30:00+00:00",
  "finished_at": "2026-01-01T08:30:15+00:00",
  "hostname": "workstation-01",
  "error": "Process exited with code 1",
  "output_tail": "Free disk: 2.4%"
}
```

Built-in chat formats automatically wrap a readable summary for:

- `slack` (`{"text": "..."}`)
- `discord` (`{"content": "..."}`)
- `dingtalk` (`{"msgtype": "text", "text": {"content": "..."}}`)
- `wecom` (`{"msgtype": "text", "text": {"content": "..."}}`)
- `feishu` / `lark` (`{"msg_type": "text", "content": {"text": "..."}}`)

## Architecture

```
schedules.yaml
      │
      ▼
  config.py ──► cron.py (5-field POSIX cron & interval parser)
      │
      ▼
 scheduler.py (hot-reload loop, slot dedup, worker threads)
      │
      ├──► state.py        (.cronlet/state.json atomic writes + .cronlet/locks/<id>.lock)
      ├──► executor.py     (subprocess execution, process-tree timeout kill, retry backoff)
      ├──► logging_utils.py (.cronlet/logs/cronlet-YYYY-MM-DD.jsonl daily rotation)
      └──► alerts.py       (stdlib urllib JSON webhook dispatcher)
```

### Runtime Files (`settings.data_dir`, default `.cronlet/`)

- `state.json` — Atomic JSON snapshot of daemon PID, last tick, running tasks, and each task's latest outcome.
- `daemon.pid` — Prevents starting duplicate daemon instances against the same data directory.
- `locks/<task_id>.lock` — Per-task PID lockfile to prevent overlapping runs across `run` and `once` (auto-reclaimed if a previous process crashed).
- `logs/cronlet-YYYY-MM-DD.jsonl` — Daily-rotated structured JSON Lines event log, pruned after `log_retention_days`.

## License

MIT — see [LICENSE](LICENSE).
