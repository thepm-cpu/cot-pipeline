"""Small helpers for showing times the way a person reads them."""

from __future__ import annotations

from datetime import datetime, timedelta
from datetime import time as dtime
from zoneinfo import ZoneInfo


def now(tz: str) -> datetime:
    return datetime.now(ZoneInfo(tz))


def fmt_when(ts: float, tz: str) -> str:
    """A timestamp as '27 Oct 23:31' in the given time zone."""
    return datetime.fromtimestamp(ts, ZoneInfo(tz)).strftime("%d %b %H:%M")


def stamp(ts: float, tz: str) -> str:
    """A timestamp as '20261027-233100', for file names that sort by time."""
    return datetime.fromtimestamp(ts, ZoneInfo(tz)).strftime("%Y%m%d-%H%M%S")


def fmt_duration(seconds: float) -> str:
    total = int(round(seconds))
    if total < 60:
        return f"{total}s"
    minutes, secs = divmod(total, 60)
    if minutes < 60:
        return f"{minutes}m {secs:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h {minutes:02d}m"


def next_run(current: datetime, times: tuple[str, ...]) -> datetime | None:
    """The next 'HH:MM' time after `current`, in current's time zone."""
    best = None
    for value in times:
        hour, minute = (int(part) for part in value.split(":"))
        for days_ahead in (0, 1):
            day = (current + timedelta(days=days_ahead)).date()
            candidate = datetime.combine(day, dtime(hour, minute), tzinfo=current.tzinfo)
            if candidate > current:
                best = candidate if best is None else min(best, candidate)
                break
    return best


def fmt_next(next_dt: datetime, current: datetime) -> str:
    day = "today" if next_dt.date() == current.date() else "tomorrow"
    return f"{day} at {next_dt:%H:%M}"
