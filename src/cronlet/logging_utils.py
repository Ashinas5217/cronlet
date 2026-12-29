"""Daily-rotating structured JSONL logging with automatic retention cleanup."""

from __future__ import annotations

import datetime as dt
import json
import sys
import threading
from pathlib import Path
from typing import Any


class StructuredLogger:
    """Thread-safe JSON Lines logger rotated daily by UTC/local calendar date."""

    def __init__(
        self,
        logs_dir: Path,
        *,
        retention_days: int = 14,
        prefix: str = "cronlet",
        echo: bool = False,
    ) -> None:
        self.logs_dir = logs_dir
        self.retention_days = max(1, retention_days)
        self.prefix = prefix
        self.echo = echo
        self._lock = threading.Lock()
        self._last_cleanup_date: str | None = None
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        self.cleanup_old_logs()

    def _now(self) -> dt.datetime:
        return dt.datetime.now().astimezone()

    def log_path_for(self, date: dt.date) -> Path:
        """Return the rotated JSONL file path for a given calendar date."""
        return self.logs_dir / f"{self.prefix}-{date.isoformat()}.jsonl"

    def log(
        self,
        event: str,
        *,
        level: str = "INFO",
        now: dt.datetime | None = None,
        **fields: Any,
    ) -> dict[str, Any]:
        """Append a single structured JSON event record to today's log file."""
        ts = now or self._now()
        date_str = ts.date().isoformat()
        record: dict[str, Any] = {
            "timestamp": ts.isoformat(timespec="seconds"),
            "level": level.upper(),
            "event": event,
        }
        for key, value in fields.items():
            if value is not None:
                record[key] = value

        line = json.dumps(record, ensure_ascii=False, default=str)
        target_file = self.log_path_for(ts.date())

        with self._lock:
            self.logs_dir.mkdir(parents=True, exist_ok=True)
            with target_file.open("a", encoding="utf-8") as fh:
                fh.write(line + "\n")

            if self._last_cleanup_date != date_str:
                self._cleanup_locked(ts.date())
                self._last_cleanup_date = date_str

        if self.echo:
            summary_parts = [
                f"{k}={v}"
                for k, v in fields.items()
                if v is not None and k not in {"output_tail"}
            ]
            suffix = f" ({', '.join(summary_parts)})" if summary_parts else ""
            print(
                f"[{record['timestamp']}] {record['level']} {event}{suffix}",
                file=sys.stdout,
                flush=True,
            )

        return record

    def cleanup_old_logs(self, today: dt.date | None = None) -> int:
        """Delete rotated JSONL files older than ``retention_days``."""
        with self._lock:
            return self._cleanup_locked(today or self._now().date())

    def _cleanup_locked(self, today: dt.date) -> int:
        cutoff = today - dt.timedelta(days=self.retention_days)
        removed = 0
        pattern = f"{self.prefix}-????-??-??.jsonl"
        for path in self.logs_dir.glob(pattern):
            stem_date = path.stem[len(self.prefix) + 1 :]
            try:
                file_date = dt.date.fromisoformat(stem_date)
            except ValueError:
                continue
            if file_date < cutoff:
                try:
                    path.unlink()
                    removed += 1
                except OSError:
                    continue
        return removed
