"""Pure-Python 5-field POSIX cron expression and interval parser.

Supported cron syntax:
- 5 space-separated fields: ``minute hour day_of_month month day_of_week``
- Wildcards (``*``), steps (``*/5``, ``10-30/5``), ranges (``1-5``), lists (``1,15,30``)
- Named months (``JAN``-``DEC``) and weekdays (``SUN``-``SAT``); both ``0`` and ``7`` mean Sunday
- Macros: ``@hourly``, ``@daily``, ``@weekly``, ``@monthly``, ``@yearly``, ``@annually``
"""

from __future__ import annotations

import calendar
import datetime as dt
import re
from dataclasses import dataclass

CRON_MACROS: dict[str, str] = {
    "@hourly": "0 * * * *",
    "@daily": "0 0 * * *",
    "@weekly": "0 0 * * 0",
    "@monthly": "0 0 1 * *",
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
}

MONTH_NAMES: dict[str, int] = {
    "jan": 1,
    "feb": 2,
    "mar": 3,
    "apr": 4,
    "may": 5,
    "jun": 6,
    "jul": 7,
    "aug": 8,
    "sep": 9,
    "oct": 10,
    "nov": 11,
    "dec": 12,
}

WEEKDAY_NAMES: dict[str, int] = {
    "sun": 0,
    "mon": 1,
    "tue": 2,
    "wed": 3,
    "thu": 4,
    "fri": 5,
    "sat": 6,
}

_INTERVAL_TOKEN_RE = re.compile(r"(\d+)\s*([smhd])", re.IGNORECASE)
_UNIT_MULTIPLIERS: dict[str, int] = {
    "s": 1,
    "m": 60,
    "h": 3600,
    "d": 86400,
}


class ScheduleParseError(ValueError):
    """Raised when a cron expression or interval duration is invalid."""


def _parse_value(
    token: str,
    minimum: int,
    maximum: int,
    names: dict[str, int] | None,
    allow_seven_as_zero: bool,
) -> int:
    raw = token.strip().lower()
    if not raw:
        raise ScheduleParseError("Empty value in cron field")
    if names and raw in names:
        return names[raw]
    if not raw.isdigit():
        raise ScheduleParseError(f"Invalid cron token '{token}'")
    val = int(raw)
    if allow_seven_as_zero and val == 7:
        return 0
    if val < minimum or val > maximum:
        raise ScheduleParseError(
            f"Cron value {val} out of allowed range [{minimum}, {maximum}]"
        )
    return val


def _parse_field(
    expr: str,
    minimum: int,
    maximum: int,
    *,
    names: dict[str, int] | None = None,
    allow_seven_as_zero: bool = False,
) -> tuple[frozenset[int], bool]:
    """Parse a single cron field into ``(allowed_values, is_restricted)``."""
    field_str = expr.strip()
    if not field_str:
        raise ScheduleParseError("Empty cron field")
    if field_str == "*":
        return frozenset(range(minimum, maximum + 1)), False

    values: set[int] = set()
    for part in field_str.split(","):
        part = part.strip()
        if not part:
            raise ScheduleParseError(f"Empty list item in cron field '{expr}'")

        step = 1
        if "/" in part:
            pieces = part.split("/")
            if len(pieces) != 2 or not pieces[1].isdigit():
                raise ScheduleParseError(f"Invalid step syntax '{part}'")
            base, step_str = pieces
            step = int(step_str)
            if step <= 0:
                raise ScheduleParseError(f"Cron step must be positive in '{part}'")
        else:
            base = part

        if base == "*":
            start, end = minimum, maximum
        elif "-" in base:
            bounds = base.split("-")
            if len(bounds) != 2:
                raise ScheduleParseError(f"Invalid range syntax '{part}'")
            start = _parse_value(bounds[0], minimum, maximum, names, allow_seven_as_zero)
            # For weekday ranges like FRI-SUN or 5-7, allow 7 as upper bound before normalizing.
            raw_end = bounds[1].strip().lower()
            if allow_seven_as_zero and raw_end in {"7", "sun"} and start > 0:
                end = 7
            else:
                end = _parse_value(bounds[1], minimum, maximum, names, allow_seven_as_zero)
            if start > end:
                raise ScheduleParseError(
                    f"Range start ({start}) exceeds range end ({end}) in '{part}'"
                )
        else:
            val = _parse_value(base, minimum, maximum, names, allow_seven_as_zero)
            if "/" in part:
                start, end = val, maximum
            else:
                values.add(val)
                continue

        for n in range(start, end + 1, step):
            values.add(0 if (allow_seven_as_zero and n == 7) else n)

    if not values:
        raise ScheduleParseError(f"Cron field '{expr}' produced no valid values")
    return frozenset(values), True


@dataclass(frozen=True)
class CronSchedule:
    """Compiled 5-field POSIX cron schedule."""

    expression: str
    minutes: frozenset[int]
    hours: frozenset[int]
    days_of_month: frozenset[int]
    months: frozenset[int]
    days_of_week: frozenset[int]
    dom_restricted: bool
    dow_restricted: bool

    @classmethod
    def parse(cls, expression: str) -> CronSchedule:
        """Parse and validate a 5-field cron expression or standard macro."""
        cleaned = expression.strip()
        if not cleaned:
            raise ScheduleParseError("Cron expression cannot be empty")
        expanded = CRON_MACROS.get(cleaned.lower(), cleaned)
        parts = expanded.split()
        if len(parts) != 5:
            raise ScheduleParseError(
                f"Expected 5 cron fields (minute hour day month weekday), got {len(parts)}: '{expression}'"
            )

        minutes, _ = _parse_field(parts[0], 0, 59)
        hours, _ = _parse_field(parts[1], 0, 23)
        dom, dom_restricted = _parse_field(parts[2], 1, 31)
        months, _ = _parse_field(parts[3], 1, 12, names=MONTH_NAMES)
        dow, dow_restricted = _parse_field(
            parts[4], 0, 6, names=WEEKDAY_NAMES, allow_seven_as_zero=True
        )
        return cls(
            expression=cleaned,
            minutes=minutes,
            hours=hours,
            days_of_month=dom,
            months=months,
            days_of_week=dow,
            dom_restricted=dom_restricted,
            dow_restricted=dow_restricted,
        )

    def _day_matches(self, year: int, month: int, day: int) -> bool:
        # Python weekday(): Mon=0..Sun=6 -> Cron weekday: Sun=0, Mon=1..Sat=6
        cron_dow = (dt.date(year, month, day).weekday() + 1) % 7
        dom_ok = day in self.days_of_month
        dow_ok = cron_dow in self.days_of_week
        if self.dom_restricted and self.dow_restricted:
            return dom_ok or dow_ok
        return dom_ok and dow_ok

    def matches(self, moment: dt.datetime) -> bool:
        """Return True if ``moment`` matches this cron schedule (at minute resolution)."""
        return (
            moment.minute in self.minutes
            and moment.hour in self.hours
            and moment.month in self.months
            and self._day_matches(moment.year, moment.month, moment.day)
        )

    def next_run(self, after: dt.datetime, max_years: int = 5) -> dt.datetime | None:
        """Return the earliest datetime strictly after ``after`` matching this schedule."""
        candidate = after.replace(second=0, microsecond=0) + dt.timedelta(minutes=1)
        limit_year = after.year + max_years

        sorted_months = sorted(self.months)
        sorted_hours = sorted(self.hours)
        sorted_minutes = sorted(self.minutes)

        while candidate.year <= limit_year:
            if candidate.month not in self.months:
                next_months = [m for m in sorted_months if m > candidate.month]
                if next_months:
                    candidate = candidate.replace(
                        month=next_months[0], day=1, hour=0, minute=0
                    )
                else:
                    candidate = candidate.replace(
                        year=candidate.year + 1,
                        month=sorted_months[0],
                        day=1,
                        hour=0,
                        minute=0,
                    )
                continue

            if not self._day_matches(candidate.year, candidate.month, candidate.day):
                days_in_month = calendar.monthrange(candidate.year, candidate.month)[1]
                if candidate.day < days_in_month:
                    candidate = candidate.replace(
                        day=candidate.day + 1, hour=0, minute=0
                    )
                else:
                    next_day = dt.date(candidate.year, candidate.month, candidate.day) + dt.timedelta(days=1)
                    candidate = candidate.replace(
                        year=next_day.year,
                        month=next_day.month,
                        day=next_day.day,
                        hour=0,
                        minute=0,
                    )
                continue

            if candidate.hour not in self.hours:
                next_hours = [h for h in sorted_hours if h > candidate.hour]
                if next_hours:
                    candidate = candidate.replace(hour=next_hours[0], minute=0)
                else:
                    next_day = candidate.date() + dt.timedelta(days=1)
                    candidate = candidate.replace(
                        year=next_day.year,
                        month=next_day.month,
                        day=next_day.day,
                        hour=0,
                        minute=0,
                    )
                continue

            if candidate.minute not in self.minutes:
                next_mins = [m for m in sorted_minutes if m > candidate.minute]
                if next_mins:
                    candidate = candidate.replace(minute=next_mins[0])
                else:
                    candidate = (candidate + dt.timedelta(hours=1)).replace(minute=0)
                continue

            return candidate

        return None


def parse_interval(value: int | float | str) -> int:
    """Parse an interval duration into positive integer seconds.

    Accepts integer seconds (e.g. ``60``) or duration strings such as
    ``"30s"``, ``"5m"``, ``"2h"``, ``"1d"``, or compound forms like ``"1h30m"``.
    """
    if isinstance(value, bool):
        raise ScheduleParseError("Interval cannot be a boolean")
    if isinstance(value, int):
        if value <= 0:
            raise ScheduleParseError(f"Interval must be positive, got {value}")
        return value
    if isinstance(value, float):
        if value <= 0 or not value.is_integer():
            raise ScheduleParseError(
                f"Interval must be a positive whole number of seconds, got {value}"
            )
        return int(value)
    if not isinstance(value, str):
        raise ScheduleParseError(f"Unsupported interval type: {type(value).__name__}")

    raw = value.strip()
    if not raw:
        raise ScheduleParseError("Interval cannot be empty")
    if raw.isdigit():
        seconds = int(raw)
        if seconds <= 0:
            raise ScheduleParseError(f"Interval must be positive, got '{value}'")
        return seconds

    total = 0
    pos = 0
    for match in _INTERVAL_TOKEN_RE.finditer(raw):
        if raw[pos : match.start()].strip():
            raise ScheduleParseError(f"Invalid interval format: '{value}'")
        amount = int(match.group(1))
        unit = match.group(2).lower()
        total += amount * _UNIT_MULTIPLIERS[unit]
        pos = match.end()

    if pos == 0 or raw[pos:].strip():
        raise ScheduleParseError(
            f"Invalid interval format: '{value}' (expected e.g. 30s, 5m, 2h, 1d)"
        )
    if total <= 0:
        raise ScheduleParseError(f"Interval must be positive, got '{value}'")
    return total
