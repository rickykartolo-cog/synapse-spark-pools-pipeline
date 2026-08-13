"""Pure date utilities shared by mock generators and ETL notebooks."""

import datetime as dt
from typing import Iterable, List


def date_key(d: dt.date) -> int:
    """Convert a date to an integer yyyymmdd date_key."""
    return int(d.strftime("%Y%m%d"))


def date_from_key(key: int) -> dt.date:
    """Convert an integer yyyymmdd date_key back to a date."""
    return dt.datetime.strptime(str(key), "%Y%m%d").date()


def date_range(start: dt.date, end: dt.date) -> List[dt.date]:
    """Return a list of dates from start to end inclusive."""
    if end < start:
        return []
    dates = []
    current = start
    while current <= end:
        dates.append(current)
        current += dt.timedelta(days=1)
    return dates


def utc_now() -> dt.datetime:
    """Return current UTC time; replaceable for tests."""
    return dt.datetime.utcnow()


def weekdays_in_range(start: dt.date, end: dt.date) -> List[dt.date]:
    """Return only Mon-Fri dates in the inclusive range."""
    return [d for d in date_range(start, end) if d.weekday() < 5]


def weekday_boost(d: dt.date, boost_days: Iterable[int] = (1, 2, 3, 4)) -> float:
    """Return a small volume boost factor for typical business days."""
    return 1.2 if d.weekday() in boost_days else 1.0
