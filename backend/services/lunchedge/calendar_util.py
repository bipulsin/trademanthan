"""NSE trading calendar helpers for LunchEdge (weekends + known holidays)."""

from __future__ import annotations

from datetime import date, timedelta
from typing import Optional, Set

from backend.services.upstox_service import NSE_KNOWN_HOLIDAYS


def known_holidays() -> Set[date]:
    out: Set[date] = set()
    for days in NSE_KNOWN_HOLIDAYS.values():
        for raw in days:
            out.add(date.fromisoformat(raw))
    return out


def is_trading_day(d: date, holidays: Optional[Set[date]] = None) -> bool:
    hol = holidays if holidays is not None else known_holidays()
    return d.weekday() < 5 and d not in hol


def next_trading_day(d: date, holidays: Optional[Set[date]] = None) -> date:
    hol = holidays if holidays is not None else known_holidays()
    cur = d + timedelta(days=1)
    for _ in range(20):
        if is_trading_day(cur, hol):
            return cur
        cur += timedelta(days=1)
    return cur


def previous_trading_day(d: date, holidays: Optional[Set[date]] = None) -> date:
    hol = holidays if holidays is not None else known_holidays()
    cur = d - timedelta(days=1)
    for _ in range(20):
        if is_trading_day(cur, hol):
            return cur
        cur -= timedelta(days=1)
    return cur
