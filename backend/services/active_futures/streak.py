"""5-minute continuous candle-run for Active Futures movers."""

from __future__ import annotations

import logging
import time
from contextlib import contextmanager
from datetime import date, datetime, time as dt_time
from typing import Any, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple

import pytz

from backend.services.active_futures.compute import apply_candle_run, continuous_last_candle_run
from backend.services.upstox_service import _parse_ts_to_aware_ist, upstox_service

logger = logging.getLogger(__name__)

IST = pytz.timezone("Asia/Kolkata")
_SLEEP_SEC = 0.05
_DAYS_BACK = 2
# Hard caps so enrich never blocks the AF job lock under Upstox RL pressure.
_ENRICH_BUDGET_SEC = 20.0
_MAX_NETWORK_FETCHES = 30
_PER_FETCH_MAX_WAIT = 2.5
# Cache: (instrument_key, bucket_hhmm) → run dict
_mem: Dict[Tuple[str, str], Dict[str, Any]] = {}


@contextmanager
def _short_candle_slot_wait(seconds: float) -> Iterator[None]:
    """Bound candle RL acquire wait for AF enrich without using scheduled 300s budget."""
    from backend.services import upstox_rate_limiter as rl

    prev: Optional[float]
    with rl._max_wait_override_lock:
        prev = rl._max_wait_override
        rl._max_wait_override = float(seconds)
    try:
        yield
    finally:
        with rl._max_wait_override_lock:
            rl._max_wait_override = prev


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


def _fetch_5m(
    instrument_key: str,
    *,
    max_wait: float = _PER_FETCH_MAX_WAIT,
) -> List[Dict[str, Any]]:
    """Fetch 5m candles with a short RL wait — never use scheduled 300s max_wait."""
    if not instrument_key or not upstox_service:
        return []
    try:
        with _short_candle_slot_wait(max_wait):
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
    max_wait: float = _PER_FETCH_MAX_WAIT,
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
    bars = completed_session_5m(
        _fetch_5m(ik, max_wait=max_wait),
        session=session,
        now=t,
    )
    run = continuous_last_candle_run(bars)
    _mem[cache_key] = run
    return run


def enrich_rows_with_candle_runs(
    rows: Iterable[Dict[str, Any]],
    *,
    session: date,
    now: Optional[datetime] = None,
    budget_sec: float = _ENRICH_BUDGET_SEC,
    max_fetches: int = _MAX_NETWORK_FETCHES,
) -> int:
    """
    Attach candle_run_* to each row that has an instrument_key.

    Best-effort: hard wall-clock budget and fetch cap so Upstox RL never blocks
    the AF publish path. Dedupes by instrument_key. Returns network fetches attempted.
    Never raises.
    """
    t = _now_ist(now)
    material = list(rows)
    keys: List[str] = []
    seen = set()
    for row in material:
        ik = str(row.get("instrument_key") or "").strip()
        if not ik or ik in seen:
            continue
        seen.add(ik)
        keys.append(ik)

    fetched = 0
    skipped = 0
    timed_out = False
    by_key: Dict[str, Dict[str, Any]] = {}
    started = time.monotonic()
    deadline = started + max(0.5, float(budget_sec))
    fetch_cap = max(0, int(max_fetches))

    try:
        for ik in keys:
            cache_key = (ik, _bucket_key(t))
            if cache_key in _mem:
                by_key[ik] = _mem[cache_key]
                continue
            if time.monotonic() >= deadline:
                timed_out = True
                skipped += 1
                by_key[ik] = continuous_last_candle_run([])
                continue
            if fetched >= fetch_cap:
                skipped += 1
                by_key[ik] = continuous_last_candle_run([])
                continue
            try:
                run = resolve_candle_run(ik, session=session, now=t)
            except Exception:
                logger.debug(
                    "active_futures candle-run resolve failed %s",
                    ik,
                    exc_info=True,
                )
                run = continuous_last_candle_run([])
            by_key[ik] = run
            fetched += 1
            if time.monotonic() >= deadline:
                timed_out = True
            elif _SLEEP_SEC > 0:
                time.sleep(_SLEEP_SEC)

        for row in material:
            ik = str(row.get("instrument_key") or "").strip()
            apply_candle_run(row, by_key.get(ik) if ik else None)
    except Exception:
        logger.warning("active_futures candle-run enrich failed", exc_info=True)
        return fetched

    elapsed = time.monotonic() - started
    if timed_out or skipped:
        logger.info(
            "active_futures candle-run enrich partial keys=%s fetches=%s skipped=%s "
            "timed_out=%s budget=%.1fs elapsed≈%.1fs",
            len(keys),
            fetched,
            skipped,
            timed_out,
            budget_sec,
            elapsed,
        )
    else:
        logger.info(
            "active_futures candle-run enrich ok keys=%s fetches=%s",
            len(keys),
            fetched,
        )
    return fetched
