"""No coaching calls at weekends, on bank holidays, or to advisers on approved leave."""

import threading
from datetime import date, datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest
import time_machine

import main
import working_days
from concepts import get_concept_definition
from workflow_engine import ConceptWorkflow, LeaveLookupError

LONDON = ZoneInfo("Europe/London")

CHRISTMAS = date(2026, 12, 25)  # Friday
BOXING_DAY_SUBSTITUTE = date(2026, 12, 28)  # Monday
NEW_YEAR = date(2027, 1, 1)  # Friday
ORDINARY_WEEKDAY = date(2026, 12, 29)  # Tuesday


class FakeQuery:
    """Records a supabase-py style query chain and returns canned rows (or raises)."""

    def __init__(self, table, rows=None, error=None):
        self.table_name = table
        self.rows = rows if rows is not None else []
        self.error = error
        self.filters = []

    def select(self, *_):
        return self

    def eq(self, col, val):
        self.filters.append(("eq", col, val))
        return self

    def lte(self, col, val):
        self.filters.append(("lte", col, val))
        return self

    def gte(self, col, val):
        self.filters.append(("gte", col, val))
        return self

    def in_(self, col, val):
        self.filters.append(("in", col, val))
        return self

    def limit(self, _):
        return self

    def execute(self):
        if self.error:
            raise self.error
        return SimpleNamespace(data=self.rows)


class FakeSupabase:
    def __init__(self, tables=None, errors=None):
        self.tables = tables or {}
        self.errors = errors or {}
        self.queries = []

    def table(self, name):
        q = FakeQuery(name, self.tables.get(name), self.errors.get(name))
        self.queries.append(q)
        return q

    def queried(self, name):
        return [q for q in self.queries if q.table_name == name]


def make_workflow(supabase, leave_table="leave_requests", concept_id="t_and_b"):
    wf = ConceptWorkflow.__new__(ConceptWorkflow)
    wf.concept = SimpleNamespace(
        concept_id=concept_id,
        supabase_lookup_mode="email",
        supabase_phone_col="phone_number",
        supabase_advisor_id_col="id",
        supabase_leave_table=leave_table,
    )
    wf._tls = threading.local()
    wf._tls.supabase = supabase
    wf.logs = []
    wf._write_concept_log = lambda kind, msg: wf.logs.append((kind, msg))
    return wf


def mongo_advisor(n):
    return {"_id": f"mongo{n}", "email": f"adviser{n}@example.com", "name": f"Adviser {n}"}


def supabase_user(n):
    return {"id": n, "email": f"adviser{n}@example.com", "phone_number": f"+44770090012{n}", "hubstaff_id": None}


# --- built-in bank holiday list ---------------------------------------------------------------


@pytest.mark.parametrize("d", [CHRISTMAS, BOXING_DAY_SUBSTITUTE, NEW_YEAR, date(2027, 3, 26), date(2027, 12, 27)])
def test_bank_holidays_are_non_working_days(d):
    assert working_days.is_non_working_day(d, env={}) is True


@pytest.mark.parametrize("d", [date(2026, 12, 26), date(2026, 12, 27)])
def test_weekends_are_non_working_days(d):
    assert working_days.is_non_working_day(d, env={}) is True


@pytest.mark.parametrize("d", [date(2026, 12, 24), ORDINARY_WEEKDAY, date(2026, 12, 30)])
def test_ordinary_weekdays_are_working_days(d):
    assert working_days.is_non_working_day(d, env={}) is False


def test_extra_non_working_days_from_env_ignores_bad_entries():
    env = {working_days.EXTRA_NON_WORKING_DAYS_ENV: "2026-12-29, not-a-date ,2026-12-31"}
    assert working_days.is_non_working_day(date(2026, 12, 29), env=env) is True
    assert working_days.is_non_working_day(date(2026, 12, 31), env=env) is True
    assert working_days.is_non_working_day(date(2026, 12, 30), env=env) is False


# --- scheduler gate (main.py) -----------------------------------------------------------------


@pytest.mark.parametrize("d", [CHRISTMAS, BOXING_DAY_SUBSTITUTE, NEW_YEAR])
def test_scheduled_daily_blocked_on_bank_holidays(d, monkeypatch):
    monkeypatch.delenv(working_days.EXTRA_NON_WORKING_DAYS_ENV, raising=False)
    assert main._scheduled_daily_allowed(datetime(d.year, d.month, d.day, 9, 30)) is False


def test_scheduled_daily_allowed_on_ordinary_weekday(monkeypatch):
    monkeypatch.delenv(working_days.EXTRA_NON_WORKING_DAYS_ENV, raising=False)
    assert main._scheduled_daily_allowed(datetime(2026, 12, 29, 9, 30)) is True


def test_scheduled_daily_runs_no_concept_on_christmas(monkeypatch):
    called = []
    monkeypatch.setattr(main, "process_concept", lambda *a, **k: called.append(a))
    with time_machine.travel(datetime(2026, 12, 25, 9, 30, tzinfo=LONDON), tick=False):
        main._scheduled_daily()
    assert called == []


# --- ConceptWorkflow.is_non_working_day -------------------------------------------------------


def test_people_manager_without_bank_holidays_table_still_blocks_christmas():
    """PM's Supabase has no bank_holidays table: the built-in list must still stop calls."""
    sb = FakeSupabase(errors={"bank_holidays": RuntimeError("relation public.bank_holidays does not exist")})
    wf = make_workflow(sb, leave_table=None, concept_id="people_manager")
    assert wf.is_non_working_day(CHRISTMAS) is True
    assert wf.is_non_working_day(BOXING_DAY_SUBSTITUTE) is True


def test_missing_bank_holidays_table_does_not_block_working_days():
    """The old patch raised here, which would have stopped every PM call on every weekday."""
    sb = FakeSupabase(errors={"bank_holidays": RuntimeError("relation public.bank_holidays does not exist")})
    wf = make_workflow(sb, leave_table=None, concept_id="people_manager")
    assert wf.is_non_working_day(ORDINARY_WEEKDAY) is False
    assert wf.is_non_working_day(ORDINARY_WEEKDAY) is False
    assert len(sb.queried("bank_holidays")) == 1  # failure cached for the day


def test_bank_holidays_table_can_add_a_day_off():
    sb = FakeSupabase(tables={"bank_holidays": [{"observed_on": "2026-12-29"}]})
    wf = make_workflow(sb)
    assert wf.is_non_working_day(ORDINARY_WEEKDAY) is True
    (q,) = sb.queried("bank_holidays")
    assert ("eq", "observed_on", "2026-12-29") in q.filters
    assert ("eq", "region", "england-and-wales") in q.filters


# --- ConceptWorkflow.is_on_leave --------------------------------------------------------------


def test_is_on_leave_queries_approved_leave_covering_today():
    sb = FakeSupabase(tables={"leave_requests": [{"id": 9}]})
    wf = make_workflow(sb)
    assert wf.is_on_leave(7, today=ORDINARY_WEEKDAY) is True
    (q,) = sb.queried("leave_requests")
    assert q.filters == [
        ("eq", "user_id", 7),
        ("eq", "status", "approved"),
        ("lte", "start_date", "2026-12-29"),
        ("gte", "end_date", "2026-12-29"),
    ]


def test_is_on_leave_false_without_matching_leave():
    wf = make_workflow(FakeSupabase(tables={"leave_requests": []}))
    assert wf.is_on_leave(7, today=ORDINARY_WEEKDAY) is False


def test_concept_without_leave_table_never_queries_leave():
    sb = FakeSupabase()
    wf = make_workflow(sb, leave_table=None, concept_id="people_manager")
    assert wf.is_on_leave(7, today=ORDINARY_WEEKDAY) is False
    assert sb.queried("leave_requests") == []


def test_leave_lookup_failure_raises():
    wf = make_workflow(FakeSupabase(errors={"leave_requests": RuntimeError("timeout")}))
    with pytest.raises(LeaveLookupError):
        wf.is_on_leave(7, today=ORDINARY_WEEKDAY)


def test_leave_tables_configured_per_concept():
    assert get_concept_definition("t_and_b")["supabase_leave_table"] == "leave_requests"
    assert get_concept_definition("people_manager")["supabase_leave_table"] is None


# --- adviser mapping (every dial path goes through it) ----------------------------------------


def _mapping_workflow(sb, users, **kw):
    wf = make_workflow(sb, **kw)
    by_email = {u["email"]: u for u in users}
    wf.fetch_supabase_user_row = lambda *, email, mongo_user_id_str: by_email.get(email)
    return wf


def test_mapping_returns_nobody_on_christmas():
    sb = FakeSupabase()
    wf = _mapping_workflow(sb, [supabase_user(1)])
    with time_machine.travel(datetime(2026, 12, 25, 9, 35, tzinfo=LONDON), tick=False):
        assert wf.map_advisors_to_supabase_phone([mongo_advisor(1)]) == []
    assert ("mapping", "no calls: weekend or bank holiday") in wf.logs


def test_mapping_skips_adviser_on_leave_and_keeps_the_rest():
    sb = FakeSupabase(tables={"leave_requests": [{"id": 1}]})
    users = [supabase_user(1), supabase_user(2)]
    wf = _mapping_workflow(sb, users)
    # Only adviser 1 is on leave.
    orig_table = sb.table

    def table(name):
        q = orig_table(name)
        if name == "leave_requests":
            q.execute = lambda q=q: SimpleNamespace(data=[{"id": 1}] if ("eq", "user_id", 1) in q.filters else [])
        return q

    sb.table = table
    with time_machine.travel(datetime(2026, 12, 29, 9, 35, tzinfo=LONDON), tick=False):
        mapped = wf.map_advisors_to_supabase_phone([mongo_advisor(1), mongo_advisor(2)])
    assert [a.supabase_advisor_id for a in mapped] == ["2"]
    assert any("mongo_user_id=mongo1 reason=on_leave" in msg for _, msg in wf.logs)


def test_mapping_skips_adviser_when_leave_lookup_fails():
    sb = FakeSupabase(errors={"leave_requests": RuntimeError("timeout")})
    wf = _mapping_workflow(sb, [supabase_user(1)])
    with time_machine.travel(datetime(2026, 12, 29, 9, 35, tzinfo=LONDON), tick=False):
        assert wf.map_advisors_to_supabase_phone([mongo_advisor(1)]) == []
    assert any("reason=leave_lookup_failed" in msg for _, msg in wf.logs)


def test_people_manager_mapping_still_dials_on_working_day_without_leave_or_holiday_tables():
    sb = FakeSupabase(errors={"bank_holidays": RuntimeError("relation does not exist")})
    wf = _mapping_workflow(sb, [supabase_user(1)], leave_table=None, concept_id="people_manager")
    with time_machine.travel(datetime(2026, 12, 29, 9, 35, tzinfo=LONDON), tick=False):
        mapped = wf.map_advisors_to_supabase_phone([mongo_advisor(1)])
    assert [a.supabase_advisor_id for a in mapped] == ["1"]


# --- recall redials ---------------------------------------------------------------------------


def test_no_redials_on_bank_holiday_even_when_ignoring_hours(monkeypatch):
    monkeypatch.setenv("RECALL_POLL_IGNORE_LONDON_HOURS", "1")
    wf = make_workflow(FakeSupabase())

    def boom():
        raise AssertionError("must not fetch recall rows on a bank holiday")

    wf.fetch_tracking_rows_for_today_recall = boom
    with time_machine.travel(datetime(2026, 12, 28, 9, 45, tzinfo=LONDON), tick=False):
        stats = wf.process_recalls_for_today()
    assert stats["recalled"] == 0
    assert ("recall", "no redials: weekend or bank holiday") in wf.logs
