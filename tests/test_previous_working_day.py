"""The coaching call reviews the last day the office was open, not a weekend, bank holiday or closure."""

from datetime import date, datetime
from zoneinfo import ZoneInfo

import pytest
import time_machine

import dates_london
import workflow_engine
from working_days import EXTRA_NON_WORKING_DAYS_ENV

LONDON = ZoneInfo("Europe/London")
CHRISTMAS_CLOSURE = "2026-12-29,2026-12-30,2026-12-31,2027-01-04"


@pytest.fixture(autouse=True)
def _no_extra_days_off(monkeypatch):
    monkeypatch.delenv(EXTRA_NON_WORKING_DAYS_ENV, raising=False)
    monkeypatch.delenv("OVERRIDE_RUN_DATE", raising=False)


@pytest.mark.parametrize(
    "today, expected",
    [
        (date(2026, 12, 22), date(2026, 12, 21)),  # Tuesday -> Monday
        (date(2026, 12, 21), date(2026, 12, 18)),  # Monday -> Friday
        (date(2026, 12, 27), date(2026, 12, 24)),  # Sunday -> Thursday (25 Dec bank holiday)
        (date(2026, 12, 29), date(2026, 12, 24)),  # Tuesday after Christmas and Boxing Day substitute
        (date(2027, 1, 4), date(2026, 12, 31)),  # Monday after New Year's Day
        (date(2027, 3, 30), date(2027, 3, 25)),  # Easter: Good Friday and Easter Monday skipped
    ],
)
def test_previous_working_day_skips_weekends_and_bank_holidays(today, expected):
    assert dates_london.previous_working_day(today) == expected


def test_reopening_after_christmas_closure_reviews_24_december(monkeypatch):
    monkeypatch.setenv(EXTRA_NON_WORKING_DAYS_ENV, CHRISTMAS_CLOSURE)
    assert dates_london.previous_working_day(date(2027, 1, 5)) == date(2026, 12, 24)


def test_without_closure_setting_reopening_reviews_4_january():
    assert dates_london.previous_working_day(date(2027, 1, 5)) == date(2027, 1, 4)


def test_default_run_date_on_5_january_uses_last_open_day(monkeypatch):
    monkeypatch.setenv(EXTRA_NON_WORKING_DAYS_ENV, CHRISTMAS_CLOSURE)
    with time_machine.travel(datetime(2027, 1, 5, 9, 30, tzinfo=LONDON), tick=False):
        assert workflow_engine.default_run_date() == "2026-12-24"
        lo, hi = dates_london.yesterday_london_utc_bounds()
    assert lo.isoformat() == "2026-12-24T00:00:00+00:00"
    assert hi.isoformat() == "2026-12-25T00:00:00+00:00"


def test_override_run_date_still_wins(monkeypatch):
    monkeypatch.setenv("OVERRIDE_RUN_DATE", "2026-12-30")
    assert workflow_engine.default_run_date() == "2026-12-30"


def test_misconfigured_days_off_list_fails_loudly(monkeypatch):
    every_day = ",".join(
        date.fromordinal(date(2027, 1, 5).toordinal() - n).isoformat() for n in range(1, 70)
    )
    monkeypatch.setenv(EXTRA_NON_WORKING_DAYS_ENV, every_day)
    with pytest.raises(RuntimeError, match=EXTRA_NON_WORKING_DAYS_ENV):
        dates_london.previous_working_day(date(2027, 1, 5))
