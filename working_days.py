"""Working-day rules for coaching calls: no calls at weekends or on England and Wales bank holidays.

The built-in list is the same for every concept, so a concept whose Supabase project has no
``bank_holidays`` table (People Manager) is still protected. Add each new year's dates here
(source: https://www.gov.uk/bank-holidays), or set ``COACHING_EXTRA_NON_WORKING_DAYS`` to a
comma-separated list of YYYY-MM-DD dates (e.g. an office closure day).
"""

from __future__ import annotations

import logging
import os
from datetime import date
from typing import FrozenSet, Mapping, Optional

logger = logging.getLogger(__name__)

EXTRA_NON_WORKING_DAYS_ENV = "COACHING_EXTRA_NON_WORKING_DAYS"

BANK_HOLIDAYS_ENGLAND_AND_WALES: FrozenSet[date] = frozenset(
    {
        # 2026
        date(2026, 1, 1),
        date(2026, 4, 3),
        date(2026, 4, 6),
        date(2026, 5, 4),
        date(2026, 5, 25),
        date(2026, 8, 31),
        date(2026, 12, 25),
        date(2026, 12, 28),  # Boxing Day (substitute day)
        # 2027
        date(2027, 1, 1),
        date(2027, 3, 26),
        date(2027, 3, 29),
        date(2027, 5, 3),
        date(2027, 5, 31),
        date(2027, 8, 30),
        date(2027, 12, 27),  # Christmas Day (substitute day)
        date(2027, 12, 28),  # Boxing Day (substitute day)
    }
)

# Last year the built-in list covers; a warning is logged once dates run past it.
LAST_LISTED_YEAR = max(d.year for d in BANK_HOLIDAYS_ENGLAND_AND_WALES)


def extra_non_working_days(env: Optional[Mapping[str, str]] = None) -> FrozenSet[date]:
    """Dates from COACHING_EXTRA_NON_WORKING_DAYS; malformed entries are logged and ignored."""
    source = os.environ if env is None else env
    raw = str(source.get(EXTRA_NON_WORKING_DAYS_ENV) or "")
    days = set()
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            days.add(date.fromisoformat(part))
        except ValueError:
            logger.warning("Ignoring invalid date %r in %s", part, EXTRA_NON_WORKING_DAYS_ENV)
    return frozenset(days)


def is_bank_holiday(d: date, env: Optional[Mapping[str, str]] = None) -> bool:
    """England and Wales bank holiday, or an extra non-working day from the environment."""
    if d.year > LAST_LISTED_YEAR:
        logger.warning(
            "Bank holiday list in working_days.py ends in %s; add %s dates", LAST_LISTED_YEAR, d.year
        )
    return d in BANK_HOLIDAYS_ENGLAND_AND_WALES or d in extra_non_working_days(env)


def is_weekend(d: date) -> bool:
    return d.weekday() >= 5


def is_non_working_day(d: date, env: Optional[Mapping[str, str]] = None) -> bool:
    """Saturday, Sunday or a bank holiday: no coaching calls or redials."""
    return is_weekend(d) or is_bank_holiday(d, env)
