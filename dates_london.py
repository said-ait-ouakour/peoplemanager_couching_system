"""Business run date helpers in Europe/London (previous working day, skipping weekends and days off)."""

from __future__ import annotations

from datetime import date, datetime, timedelta, time, timezone
from typing import Optional, Tuple, Union
from zoneinfo import ZoneInfo

from working_days import EXTRA_NON_WORKING_DAYS_ENV, is_non_working_day

LONDON = ZoneInfo("Europe/London")

# Guards against a misconfigured day-off list looping forever.
_MAX_LOOKBACK_DAYS = 60


def previous_working_day(d: date) -> date:
    """
    Last working day before `d`: skips weekends, England and Wales bank holidays and the extra
    days off in COACHING_EXTRA_NON_WORKING_DAYS (see ``working_days``).

    - Tuesday after an ordinary Monday -> Monday
    - Monday -> previous Friday (or earlier if that Friday was a bank holiday)
    - Tuesday 5 Jan 2027 with 29-31 Dec and 4 Jan as extra days off -> Thursday 24 Dec 2026
    """
    prev = d - timedelta(days=1)
    for _ in range(_MAX_LOOKBACK_DAYS):
        if not is_non_working_day(prev):
            return prev
        prev -= timedelta(days=1)
    raise RuntimeError(
        f"No working day in the {_MAX_LOOKBACK_DAYS} days before {d.isoformat()}; "
        f"check {EXTRA_NON_WORKING_DAYS_ENV}"
    )


def london_today_date() -> date:
    """Current calendar date in Europe/London."""
    return datetime.now(LONDON).date()


def yesterday_london_date() -> date:
    """Backward-compatible alias: previous working day in London."""
    return previous_working_day(london_today_date())


def yesterday_london_iso() -> str:
    """YYYY-MM-DD for previous working day in London (default run_date everywhere)."""
    return yesterday_london_date().isoformat()


def yesterday_london_weekday_name() -> str:
    """Weekday name for previous working day in London (e.g., Friday)."""
    return yesterday_london_date().strftime("%A")


def _coerce_run_date(run_date: Optional[Union[str, date]]) -> date:
    if run_date is None:
        return yesterday_london_date()
    if isinstance(run_date, date):
        return run_date
    return date.fromisoformat(run_date)


def yesterday_london_utc_bounds(
    run_date: Optional[Union[str, date]] = None,
) -> Tuple[datetime, datetime]:
    """
    Start of yesterday London and start of today London, as UTC-aware datetimes.
    Mongo half-open range on UTC datetimes: {"$gte": start_utc, "$lt": end_utc}.
    """
    y = _coerce_run_date(run_date)
    start_london = datetime.combine(y, time.min, tzinfo=LONDON)
    end_london = start_london + timedelta(days=1)
    return (start_london.astimezone(timezone.utc), end_london.astimezone(timezone.utc))
