"""Command-line interface for cronlet."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Sequence

from cronlet import __version__
from cronlet.config import ConfigError, load_config, validate_config_file
from cronlet.logging_utils import StructuredLogger
from cronlet.scheduler import SchedulerDaemon, compute_next_run, run_task_with_lifecycle
from cronlet.state import StateStore, is_pid_alive


def _default_config_path() -> str:
    return os.environ.get("CRONLET_CONFIG", "schedules.yaml")


def _cmd_validate(args: argparse.Namespace) -> int:
    cfg, errors = validate_config_file(args.config)
    if errors or cfg is None:
        print(f"INVALID configuration ({args.config}):", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    enabled_count = sum(1 for t in cfg.tasks if t.enabled)
    print(f"OK: {cfg.source_path}")
    print(
        f"Tasks: {len(cfg.tasks)} total ({enabled_count} enabled) | "
        f"Tick: {cfg.settings.tick_seconds}s | "
        f"Data dir: {cfg.settings.data_dir} | "
        f"Webhook: {'enabled (' + cfg.webhook.format + ')' if cfg.webhook.enabled else 'disabled'}"
    )
    for task in cfg.tasks:
        state_flag = "ON " if task.enabled else "OFF"
        print(
            f"  [{state_flag}] {task.id:<20} {task.schedule_label:<22} "
            f"timeout={task.timeout_seconds}s retries={task.retries}"
        )
    return 0


def _cmd_run(args: argparse.Namespace) -> int:
    try:
        daemon = SchedulerDaemon(
            args.config,
            tick_seconds_override=args.tick_seconds,
            echo_logs=not args.quiet,
        )
    except ConfigError as exc:
        print(str(exc), file=sys.stderr)
        return 1

    return daemon.run(max_ticks=args.max_ticks)


def _cmd_once(args: argparse.Namespace) -> int:
    try:
        cfg = load_config(args.config)
    except ConfigError as exc:
        print(str(exc), file=sys.stderr)
        return 1

    task = cfg.get_task(args.task)
    if task is None:
        available = ", ".join(t.id for t in cfg.tasks)
        print(
            f"Task '{args.task}' not found in {cfg.source_path}. Available tasks: {available}",
            file=sys.stderr,
        )
        return 2

    state_store = StateStore(cfg.settings.data_dir / "state.json")
    logger = StructuredLogger(
        cfg.settings.data_dir / "logs",
        retention_days=cfg.settings.log_retention_days,
        echo=False,
    )

    result = run_task_with_lifecycle(
        cfg,
        task,
        state_store,
        logger,
        send_alerts=not args.no_alert,
    )

    if result.output:
        print(result.output.rstrip())
    print(
        f"[{result.status.upper()}] task={result.task_id} "
        f"exit_code={result.exit_code} attempts={result.attempts} "
        f"duration={result.duration_seconds:.2f}s"
    )
    if result.error:
        print(f"Error: {result.error}", file=sys.stderr)
    return 0 if result.ok else 1


def _cmd_status(args: argparse.Namespace) -> int:
    try:
        cfg = load_config(args.config)
    except ConfigError as exc:
        print(str(exc), file=sys.stderr)
        return 1

    state_store = StateStore(cfg.settings.data_dir / "state.json")
    state = state_store.load()
    daemon_info = state.get("daemon") or {}
    pid = daemon_info.get("pid")
    alive = is_pid_alive(int(pid)) if isinstance(pid, int) else False
    tasks_state = state.get("tasks") or {}
    running_set = set(daemon_info.get("running_tasks") or [])

    rows: list[dict[str, object]] = []
    for task in cfg.tasks:
        ts = tasks_state.get(task.id) if isinstance(tasks_state, dict) else None
        ts = ts if isinstance(ts, dict) else {}
        next_dt = compute_next_run(task, ts)
        status_val = "running" if (alive and task.id in running_set) else ts.get("status", "never")
        rows.append(
            {
                "id": task.id,
                "enabled": task.enabled,
                "schedule": task.schedule_label,
                "status": status_val,
                "exit_code": ts.get("exit_code"),
                "duration_seconds": ts.get("duration_seconds"),
                "attempts": ts.get("attempts"),
                "last_started_at": ts.get("started_at"),
                "last_finished_at": ts.get("finished_at"),
                "next_run_at": next_dt.isoformat(timespec="seconds") if next_dt else None,
                "error": ts.get("error", ""),
            }
        )

    if args.json:
        payload = {
            "config": str(cfg.source_path),
            "daemon": {
                "pid": pid,
                "alive": alive,
                "started_at": daemon_info.get("started_at"),
                "last_tick_at": daemon_info.get("last_tick_at"),
                "running_tasks": sorted(running_set) if alive else [],
            },
            "tasks": rows,
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    daemon_state = f"running (pid={pid})" if alive else "stopped"
    last_tick = daemon_info.get("last_tick_at") or "-"
    print(f"Daemon: {daemon_state} | Last tick: {last_tick} | Config: {cfg.source_path}")
    print(
        f"{'TASK':<20} {'ON':<4} {'SCHEDULE':<20} {'STATUS':<10} "
        f"{'EXIT':<5} {'DURATION':<9} {'LAST RUN':<20} {'NEXT RUN'}"
    )
    print("-" * 112)
    for row in rows:
        on_str = "yes" if row["enabled"] else "no"
        exit_str = "-" if row["exit_code"] is None else str(row["exit_code"])
        dur_val = row["duration_seconds"]
        dur_str = "-" if dur_val is None else f"{float(dur_val):.2f}s"
        last_run = str(row["last_started_at"] or "-")[:19]
        next_run = str(row["next_run_at"] or "-")[:19]
        print(
            f"{str(row['id']):<20} {on_str:<4} {str(row['schedule']):<20} "
            f"{str(row['status']):<10} {exit_str:<5} {dur_str:<9} {last_run:<20} {next_run}"
        )
    return 0


def build_parser() -> argparse.ArgumentParser:
    """Create the top-level argparse parser for cronlet."""
    parser = argparse.ArgumentParser(
        prog="cronlet",
        description="Lightweight local YAML-driven task scheduler with retries, daily JSONL logs, and webhook alerts.",
    )
    parser.add_argument(
        "-V",
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )

    subparsers = parser.add_subparsers(dest="subcommand", required=True)

    p_val = subparsers.add_parser(
        "validate",
        help="Validate schedules.yaml syntax, cron/interval schedules, and alert config",
    )
    p_val.add_argument(
        "-c",
        "--config",
        default=_default_config_path(),
        help="Path to schedules.yaml (default: schedules.yaml or $CRONLET_CONFIG)",
    )
    p_val.set_defaults(func=_cmd_validate)

    p_run = subparsers.add_parser(
        "run",
        help="Start the scheduler daemon loop (hot-reloads schedules.yaml on change)",
    )
    p_run.add_argument(
        "-c",
        "--config",
        default=_default_config_path(),
        help="Path to schedules.yaml (default: schedules.yaml or $CRONLET_CONFIG)",
    )
    p_run.add_argument(
        "--tick-seconds",
        type=int,
        default=None,
        help="Override scheduler poll interval in seconds",
    )
    p_run.add_argument(
        "--max-ticks",
        type=int,
        default=None,
        help="Stop after N ticks (useful for testing or bounded runs)",
    )
    p_run.add_argument(
        "-q",
        "--quiet",
        action="store_true",
        help="Do not echo structured log lines to stdout",
    )
    p_run.set_defaults(func=_cmd_run)

    p_once = subparsers.add_parser(
        "once",
        help="Run a single configured task immediately",
    )
    p_once.add_argument(
        "task",
        help="Task ID defined in schedules.yaml",
    )
    p_once.add_argument(
        "-c",
        "--config",
        default=_default_config_path(),
        help="Path to schedules.yaml (default: schedules.yaml or $CRONLET_CONFIG)",
    )
    p_once.add_argument(
        "--no-alert",
        action="store_true",
        help="Suppress webhook alerts for this manual run",
    )
    p_once.set_defaults(func=_cmd_once)

    p_status = subparsers.add_parser(
        "status",
        help="Show daemon state and the latest run status for every configured task",
    )
    p_status.add_argument(
        "-c",
        "--config",
        default=_default_config_path(),
        help="Path to schedules.yaml (default: schedules.yaml or $CRONLET_CONFIG)",
    )
    p_status.add_argument(
        "--json",
        action="store_true",
        help="Output machine-readable JSON",
    )
    p_status.set_defaults(func=_cmd_status)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point."""
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
