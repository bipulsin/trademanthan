"""Daily MTF trend: continuous/current futures candles if >= 100 bars, else cash equity."""

from __future__ import annotations

import logging
import time
from datetime import date, datetime, time as dt_time
from typing import Any, Dict, List, Optional, Tuple

import pytz

from backend.services.active_futures.compute import (
    MIN_DAILY_CANDLES,
    attach_ema_fields,
    completed_daily_candles,
    compute_daily_trend,
)
from backend.services.active_futures import persistence as dbp
from backend.services.market_holiday import should_skip_scheduled_market_jobs_ist
from backend.services.upstox_service import _parse_ts_to_aware_ist, upstox_service

logger = logging.getLogger(__name__)

IST = pytz.timezone("Asia/Kolkata")
_DAYS_BACK = 220
_SLEEP_SEC = 0.12
_mem: Dict[Tuple[str, str], Dict[str, Any]] = {}


def _today_ist(now: Optional[datetime] = None) -> date:
    if now is None:
        return datetime.now(IST).date()
    if now.tzinfo is None:
        now = IST.localize(now)
    return now.astimezone(IST).date()


def include_today_candle(now: Optional[datetime] = None) -> bool:
    """Today's daily bar is complete only after 15:30 IST on a trading day."""
    if now is None:
        now = datetime.now(IST)
    elif now.tzinfo is None:
        now = IST.localize(now)
    else:
        now = now.astimezone(IST)
    if should_skip_scheduled_market_jobs_ist(now):
        return True
    return now.time() >= dt_time(15, 30)


def _normalize_candles(raw: Optional[List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for c in raw or []:
        ts = _parse_ts_to_aware_ist(c.get("timestamp"))
        if ts is None:
            continue
        try:
            out.append(
                {
                    "date": ts.date().isoformat(),
                    "open": float(c.get("open") or 0),
                    "high": float(c.get("high") or 0),
                    "low": float(c.get("low") or 0),
                    "close": float(c.get("close") or 0),
                }
            )
        except (TypeError, ValueError):
            continue
    return out


def _fetch_daily(instrument_key: str) -> List[Dict[str, Any]]:
    if not instrument_key or not upstox_service:
        return []
    raw = upstox_service.get_historical_candles_by_instrument_key(
        instrument_key, interval="days/1", days_back=_DAYS_BACK
    )
    return _normalize_candles(raw)


def _completed_for(
    instrument_key: str,
    *,
    today_iso: str,
    include_today: bool,
) -> List[Dict[str, Any]]:
    bars = _fetch_daily(instrument_key)
    return completed_daily_candles(bars, today_iso=today_iso, include_today=include_today)


def resolve_trend_for_symbol(
    row: Dict[str, str],
    *,
    as_of: date,
    include_today: bool,
    force: bool = False,
) -> Dict[str, Any]:
    symbol = row["symbol"]
    cache_key = (symbol, as_of.isoformat())
    if not force:
        hit = _mem.get(cache_key)
        if hit and "ema_bars" in hit:
            return hit
        cached = dbp.load_trend_cache(symbol, as_of)
        if cached and "ema_bars" in cached:
            _mem[cache_key] = cached
            return cached

    today_iso = _today_ist().isoformat()
    source = "none"
    completed: List[Dict[str, Any]] = []

    fut_key = (row.get("future_key") or "").strip()
    eq_key = (row.get("equity_key") or "").strip()

    if fut_key:
        try:
            fut_bars = _completed_for(fut_key, today_iso=today_iso, include_today=include_today)
        except Exception:
            logger.debug("active_futures futures candles failed %s", symbol, exc_info=True)
            fut_bars = []
        if len(fut_bars) >= MIN_DAILY_CANDLES:
            completed = fut_bars
            source = "futures"
        time.sleep(_SLEEP_SEC)

    if len(completed) < MIN_DAILY_CANDLES and eq_key:
        try:
            eq_bars = _completed_for(eq_key, today_iso=today_iso, include_today=include_today)
        except Exception:
            logger.debug("active_futures equity candles failed %s", symbol, exc_info=True)
            eq_bars = []
        if len(eq_bars) >= len(completed):
            completed = eq_bars
            source = "equity"
        time.sleep(_SLEEP_SEC)

    details = compute_daily_trend(completed)
    attach_ema_fields(details, completed)
    details["source"] = source
    last_bar = None
    if completed:
        try:
            last_bar = date.fromisoformat(str(completed[-1]["date"])[:10])
        except ValueError:
            last_bar = None
    details["last_bar_date"] = last_bar.isoformat() if last_bar else None
    _mem[cache_key] = details
    try:
        dbp.save_trend_cache(symbol, as_of, details, last_bar_date=last_bar, source=source)
    except Exception:
        logger.debug("active_futures trend cache save skipped %s", symbol, exc_info=True)
    return details


def ensure_trends(
    universe: List[Dict[str, str]],
    *,
    as_of: date,
    include_today: bool,
) -> Dict[str, Dict[str, Any]]:
    out: Dict[str, Dict[str, Any]] = {}
    for row in universe:
        try:
            out[row["symbol"]] = resolve_trend_for_symbol(
                row, as_of=as_of, include_today=include_today
            )
        except Exception:
            logger.exception("active_futures trend failed %s", row.get("symbol"))
            failed = compute_daily_trend([])
            attach_ema_fields(failed, [])
            out[row["symbol"]] = failed
    return out
