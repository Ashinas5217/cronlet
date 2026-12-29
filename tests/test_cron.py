"""Tests for cron expression and interval parsing."""

from __future__ import annotations

import datetime as dt

import pytest

from cronlet.cron import CronSchedule, ScheduleParseError, parse_interval


def test_cron_basic_match_and_next_run() -> None:
    sched = CronSchedule.parse("*/15 9-17 * * 1-5")
    # Monday 2026-01-05 09:15 -> matches
    assert sched.matches(dt.datetime(2026, 1, 5, 9, 15))
    # Monday 2026-01-05 09:14 -> does not match
    assert not sched.matches(dt.datetime(2026, 1, 5, 9, 14))
    # Sunday 2026-01-04 09:15 -> weekday excluded
    assert not sched.matches(dt.datetime(2026, 1, 4, 9, 15))

    nxt = sched.next_run(dt.datetime(2026, 1, 5, 9, 15))
    assert nxt == dt.datetime(2026, 1, 5, 9, 30)

    # Friday 17:45 -> skips weekend to Monday 09:00
    nxt_week = sched.next_run(dt.datetime(2026, 1, 9, 17, 45))
    assert nxt_week == dt.datetime(2026, 1, 12, 9, 0)


def test_cron_named_months_weekdays_and_macros() -> None:
    sched = CronSchedule.parse("0 8 1 JAN,JUL MON-FRI")
    assert 1 in sched.months and 7 in sched.months
    assert sched.days_of_week == frozenset({1, 2, 3, 4, 5})
    # Vixie cron OR rule when both DOM and DOW are restricted:
    # 2026-01-02 is a Friday (DOW matches even though DOM=2)
    assert sched.matches(dt.datetime(2026, 1, 2, 8, 0))
    # 2026-07-04 is a Saturday, DOM=4 -> neither matches
    assert not sched.matches(dt.datetime(2026, 7, 4, 8, 0))

    sunday_seven = CronSchedule.parse("30 6 * * 7")
    assert sunday_seven.matches(dt.datetime(2026, 1, 4, 6, 30))

    daily = CronSchedule.parse("@daily")
    assert daily.matches(dt.datetime(2026, 1, 4, 0, 0))
    assert not daily.matches(dt.datetime(2026, 1, 4, 0, 1))


@pytest.mark.parametrize(
    "bad_expr",
    [
        "",
        "* * *",
        "60 * * * *",
        "* 24 * * *",
        "* * 0 * *",
        "* * * 13 *",
        "* * * * 8",
        "*/0 * * * *",
        "10-5 * * * *",
        "abc * * * *",
    ],
)
def test_cron_invalid_expressions(bad_expr: str) -> None:
    with pytest.raises(ScheduleParseError):
        CronSchedule.parse(bad_expr)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (30, 30),
        ("45", 45),
        ("30s", 30),
        ("5m", 300),
        ("2h", 7200),
        ("1d", 86400),
        ("1h30m", 5400),
    ],
)
def test_parse_interval_valid(raw: int | str, expected: int) -> None:
    assert parse_interval(raw) == expected


@pytest.mark.parametrize("bad_val", [0, -5, "", "0s", "5w", "abc", True, 1.5])
def test_parse_interval_invalid(bad_val: object) -> None:
    with pytest.raises(ScheduleParseError):
        parse_interval(bad_val)  # type: ignore[arg-type]
