"""5-minute continuous candle-run for Active Futures movers."""

from __future__ import annotations

import logging
import time
from datetime import date, datetime, time as dt_time
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import pytz

from backend.services.active_futures.compute import apply_candle_run, continuous_last_candle_run
from backend.services.upstox_service import _parse_ts_to_aware_ist, upstox_service

logger = logging.getLogger(__name__)

IST = pytz.timezone("Asia/Kolkata")
_SLEEP_SEC = 0.1
_DAYS_BACK = 2
# Cache: (instrument_key, bucket_hhmm) → run dict
_mem: Dict[Tuple[str, str], Dict[str, Any]] = {}


def _now_ist(now: Optional[datetime] = None) -> datetime:
    if now is None:
        return datetime.now(IST)
    if now.tzinfo is None:
        return IST.localize(now)
    return now.astimezone(IST)


def _bucket_key(now: datetime) -> str:
    """5-minute wall-clock bucket for cache invalidation when a new bar completes."""
    t = _now_ist(now)
    m = (t.minute // 5) * 5
    return t.strftime("%Y-%m-%d ") + f"{t.hour:02d}:{m:02d}"


def _forming_bar_start(now: datetime) -> datetime:
    t = _now_ist(now)
    m = (t.minute // 5) * 5
    return t.replace(minute=m, second=0, microsecond=0)


def _normalize_5m(raw: Optional[List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for c in raw or []:
        ts = _parse_ts_to_aware_ist(c.get("timestamp"))
        if ts is None:
            continue
        try:
            out.append(
                {
                    "timestamp": ts,
                    "open": float(c.get("open") or 0),
                    "high": float(c.get("high") or 0),
                    "low": float(c.get("low") or 0),
                    "close": float(c.get("close") or 0),
                }
            )
        except (TypeError, ValueError):
            continue
    out.sort(key=lambda x: x["timestamp"])
    return out


def completed_session_5m(
    candles: Sequence[Dict[str, Any]],
    *,
    session: date,
    now: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    """
    Oldest-first completed 5m bars for the session day.
    Drops the currently forming bar (timestamp == floor_5m(now)).
    """
    t = _now_ist(now)
    cut = _forming_bar_start(t)
    session_open = IST.localize(datetime.combine(session, dt_time(9, 15)))
    out: List[Dict[str, Any]] = []
    for c in candles:
        ts = c.get("timestamp")
        if not isinstance(ts, datetime):
            continue
        if ts.tzinfo is None:
            ts = IST.localize(ts)
        else:
            ts = ts.astimezone(IST)
        if ts.date() != session:
            continue
        if ts < session_open:
            continue
        if ts >= cut:
            continue
        out.append(c)
    return out


def _fetch_5m(instrument_key: str) -> List[Dict[str, Any]]:
    if not instrument_key or not upstox_service:
        return []
    try:
        from backend.services.upstox_rate_limiter import scheduled_candle_worker

        with scheduled_candle_worker():
            raw = upstox_service.get_historical_candles_by_instrument_key(
                instrument_key,
                interval="minutes/5",
                days_back=_DAYS_BACK,
            )
    except Exception:
        logger.debug("active_futures 5m fetch failed %s", instrument_key, exc_info=True)
        return []
    return _normalize_5m(raw)


def resolve_candle_run(
    instrument_key: str,
    *,
    session: date,
    now: Optional[datetime] = None,
    force: bool = False,
) -> Dict[str, Any]:
    """Return continuous_last_candle_run result for one futures key (cached per 5m bucket)."""
    empty = continuous_last_candle_run([])
    ik = (instrument_key or "").strip()
    if not ik:
        return empty
    t = _now_ist(now)
    cache_key = (ik, _bucket_key(t))
    if not force:
        hit = _mem.get(cache_key)
        if hit is not None:
            return hit
    bars = completed_session_5m(_fetch_5m(ik), session=session, now=t)
    run = continuous_last_candle_run(bars)
    _mem[cache_key] = run
    return run


def enrich_rows_with_candle_runs(
    rows: Iterable[Dict[str, Any]],
    *,
    session: date,
    now: Optional[datetime] = None,
) -> int:
    """
    Attach candle_run_* to each row that has an instrument_key.
    Dedupes fetches by instrument_key. Returns number of network fetches attempted.
    """
    t = _now_ist(now)
    material = list(rows)
    # Preserve order; unique keys
    keys: List[str] = []
    seen = set()
    for row in material:
        ik = str(row.get("instrument_key") or "").strip()
        if not ik or ik in seen:
            continue
        seen.add(ik)
        keys.append(ik)

    fetched = 0
    by_key: Dict[str, Dict[str, Any]] = {}
    for ik in keys:
        cache_key = (ik, _bucket_key(t))
        if cache_key in _mem:
            by_key[ik] = _mem[cache_key]
            continue
        run = resolve_candle_run(ik, session=session, now=t)
        by_key[ik] = run
        fetched += 1
        time.sleep(_SLEEP_SEC)

    for row in material:
        ik = str(row.get("instrument_key") or "").strip()
        apply_candle_run(row, by_key.get(ik) if ik else None)
    return fetched
