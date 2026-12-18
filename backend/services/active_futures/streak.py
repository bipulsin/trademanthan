"""15-minute continuous candle-run + RVOL for Active Futures movers."""

from __future__ import annotations

import logging
import time
from contextlib import contextmanager
from datetime import date, datetime, time as dt_time
from typing import Any, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple

import pytz

from backend.services.active_futures.compute import (
    RVOL_LOOKBACK_DAYS,
    RVOL_MIN_DAYS,
    apply_candle_run,
    apply_rvol,
    build_tod_volume_averages,
    compute_slot_rvol,
    continuous_last_candle_run,
    floor_15m_ist,
    resample_5m_to_15m,
    tod_hhmm,
)
from backend.services.lunchedge.calendar_util import previous_trading_day
from backend.services.upstox_service import _parse_ts_to_aware_ist, upstox_service

logger = logging.getLogger(__name__)

IST = pytz.timezone("Asia/Kolkata")
_SLEEP_SEC = 0.05
_STREAK_DAYS_BACK = 2
_RVOL_CALENDAR_DAYS = 18  # ~10 trading days + buffer
# Hard caps so enrich never blocks the AF job lock under Upstox RL pressure.
# Budget/fetches sized for full ±1% gainer+loser panels (interleaved), not top-N only.
_ENRICH_BUDGET_SEC = 45.0
_MAX_NETWORK_FETCHES = 80
_PER_FETCH_MAX_WAIT = 2.5
# Cache: (instrument_key, bucket_hhmm) → metrics dict (run + rvol)
_mem: Dict[Tuple[str, str], Dict[str, Any]] = {}
# Last successful metrics by instrument_key (any bucket) — used when budget/cap skips
_last_by_ik: Dict[str, Dict[str, Any]] = {}
# Cache: (instrument_key, session_iso) → TOD average pack (built once per day)
_tod_mem: Dict[Tuple[str, str], Dict[str, Any]] = {}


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
    """
    Cache invalidation key for streak + completed-slot RVOL.

    Floors to the NSE 15m bar start so metrics refresh when a new 15m
    candle completes (LTP still refreshes on the ~5m AF job cycle).
    """
    floored = floor_15m_ist(_now_ist(now))
    return floored.strftime("%Y-%m-%d %H:%M")


def _forming_bar_start(now: datetime) -> datetime:
    return floor_15m_ist(_now_ist(now))


def _normalize_bars(raw: Optional[List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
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
                    "volume": float(c.get("volume") or 0),
                }
            )
        except (TypeError, ValueError):
            continue
    out.sort(key=lambda x: x["timestamp"])
    return out


def session_15m_bars(
    candles: Sequence[Dict[str, Any]],
    *,
    session: date,
    now: Optional[datetime] = None,
    include_forming: bool = False,
) -> List[Dict[str, Any]]:
    """
    Oldest-first 15m bars for the session day.

    When ``include_forming`` is False (default: streak + RVOL), drops the
    currently forming bar (timestamp == floor_15m(now)) so metrics use the
    last completed 15m slot only.

    When True, keeps the in-progress bar (legacy / diagnostics). After the
    last session slot completes (or outside hours), both modes yield the same
    last completed bar.
    """
    t = _now_ist(now)
    cut = _forming_bar_start(t)
    session_open = IST.localize(datetime.combine(session, dt_time(9, 15)))
    # Last NSE equity FUT 15m slot starts 15:15; after close always include it.
    session_last_slot = IST.localize(datetime.combine(session, dt_time(15, 15)))
    after_close = t >= IST.localize(datetime.combine(session, dt_time(15, 30)))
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
        if ts > session_last_slot:
            continue
        if include_forming or after_close:
            # Keep forming bar (ts == cut); drop only future slots.
            if ts > cut and not after_close:
                continue
        else:
            if ts >= cut:
                continue
        out.append({**c, "timestamp": ts})
    return out


def completed_session_15m(
    candles: Sequence[Dict[str, Any]],
    *,
    session: date,
    now: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    """Oldest-first completed 15m bars (drops currently forming bar)."""
    return session_15m_bars(
        candles, session=session, now=now, include_forming=False
    )


# Back-compat alias used by older tests / imports
completed_session_5m = completed_session_15m


def _prior_trading_dates(session: date, n: int = RVOL_LOOKBACK_DAYS) -> List[date]:
    out: List[date] = []
    d = previous_trading_day(session)
    for _ in range(max(1, int(n)) * 3):
        if len(out) >= int(n):
            break
        out.append(d)
        d = previous_trading_day(d)
    return list(reversed(out))


def _fetch_candles(
    instrument_key: str,
    *,
    interval: str,
    days_back: int,
    max_wait: float = _PER_FETCH_MAX_WAIT,
) -> List[Dict[str, Any]]:
    if not instrument_key or not upstox_service:
        return []
    try:
        with _short_candle_slot_wait(max_wait):
            raw = upstox_service.get_historical_candles_by_instrument_key(
                instrument_key,
                interval=interval,
                days_back=days_back,
            )
    except Exception:
        logger.debug(
            "active_futures candle fetch failed %s interval=%s",
            instrument_key,
            interval,
            exc_info=True,
        )
        return []
    return _normalize_bars(raw)


def _fetch_15m(
    instrument_key: str,
    *,
    days_back: int = _STREAK_DAYS_BACK,
    max_wait: float = _PER_FETCH_MAX_WAIT,
) -> List[Dict[str, Any]]:
    """Fetch 15m candles; if empty, resample 5m → session-aligned 15m."""
    bars = _fetch_candles(
        instrument_key,
        interval="minutes/15",
        days_back=days_back,
        max_wait=max_wait,
    )
    if bars:
        return bars
    bars5 = _fetch_candles(
        instrument_key,
        interval="minutes/5",
        days_back=days_back,
        max_wait=max_wait,
    )
    if not bars5:
        return []
    return resample_5m_to_15m(bars5)


# Back-compat for tests that monkeypatch _fetch_5m
def _fetch_5m(
    instrument_key: str,
    *,
    max_wait: float = _PER_FETCH_MAX_WAIT,
) -> List[Dict[str, Any]]:
    return _fetch_15m(instrument_key, days_back=_STREAK_DAYS_BACK, max_wait=max_wait)


def _empty_metrics() -> Dict[str, Any]:
    run = continuous_last_candle_run([])
    return {
        "color": run.get("color"),
        "count": int(run.get("count") or 0),
        "label": run.get("label"),
        "rvol": None,
        "rvol_days": 0,
        "rvol_slot_volume": None,
        "rvol_avg_volume": None,
        "day_volume": None,
        "rvol_tod": None,
    }


def _metrics_from_bars(
    streak_bars: Sequence[Dict[str, Any]],
    rvol_bars: Sequence[Dict[str, Any]],
    *,
    session: date,
    tod_pack: Dict[str, Any],
    instrument_key: str = "",
) -> Dict[str, Any]:
    """
    Streak and RVOL both from completed 15m bars only.

    RVOL numerator = volume of the last completed 15m slot; denominator =
    same-TOD average over prior trading days (TOD pack excludes today).
    """
    run = continuous_last_candle_run(streak_bars)
    day_vol = 0.0
    for c in rvol_bars:
        try:
            day_vol += float(c.get("volume") or 0)
        except (TypeError, ValueError):
            pass
    rvol = None
    rvol_days = 0
    slot_vol = None
    avg_vol = None
    tod = None
    if rvol_bars:
        last = rvol_bars[-1]
        tod = tod_hhmm(last["timestamp"])
        try:
            slot_vol = float(last.get("volume") or 0)
        except (TypeError, ValueError):
            slot_vol = None
        avgs = (tod_pack or {}).get("averages") or {}
        counts = (tod_pack or {}).get("counts") or {}
        avg_vol = avgs.get(tod)
        rvol_days = int(counts.get(tod) or 0)
        if avg_vol is not None and slot_vol is not None:
            rvol = compute_slot_rvol(slot_vol, avg_vol)
    logger.debug(
        "active_futures rvol ik=%s session=%s tod=%s slot_vol=%s avg_vol=%s "
        "days=%s rvol=%s streak_bars=%s rvol_bars=%s",
        instrument_key,
        session.isoformat() if hasattr(session, "isoformat") else session,
        tod,
        slot_vol,
        avg_vol,
        rvol_days,
        None if rvol is None else round(float(rvol), 1),
        len(streak_bars),
        len(rvol_bars),
    )
    return {
        "color": run.get("color"),
        "count": int(run.get("count") or 0),
        "label": run.get("label"),
        "rvol": None if rvol is None else float(rvol),
        "rvol_days": rvol_days,
        "rvol_slot_volume": slot_vol,
        "rvol_avg_volume": None if avg_vol is None else float(avg_vol),
        "day_volume": round(day_vol, 2) if rvol_bars else None,
        "rvol_tod": tod,
    }


def interleave_gainers_losers(
    gainers: Sequence[Dict[str, Any]],
    losers: Sequence[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """
    Round-robin gainer/loser rows so enrich budget is shared fairly.

    Without this, ``gainers + losers`` + a fetch cap leaves the entire Losers
    panel blank whenever gainers alone exceed the cap.
    """
    out: List[Dict[str, Any]] = []
    i = j = 0
    while i < len(gainers) or j < len(losers):
        if i < len(gainers):
            out.append(gainers[i])
            i += 1
        if j < len(losers):
            out.append(losers[j])
            j += 1
    return out


def _stale_metrics(ik: str) -> Dict[str, Any]:
    hit = _last_by_ik.get(ik)
    if hit is not None:
        return dict(hit)
    return _empty_metrics()


def _ensure_tod_pack(
    instrument_key: str,
    *,
    session: date,
    max_wait: float,
) -> Tuple[Dict[str, Any], List[Dict[str, Any]], bool]:
    """
    Return (tod_pack, long_bars, did_network_fetch).
    TOD averages are built once per instrument+session day.
    """
    tod_key = (instrument_key, session.isoformat())
    hit = _tod_mem.get(tod_key)
    if hit is not None:
        return hit, list(hit.get("_bars") or []), False

    long_bars = _fetch_15m(
        instrument_key,
        days_back=_RVOL_CALENDAR_DAYS,
        max_wait=max_wait,
    )
    priors = _prior_trading_dates(session, RVOL_LOOKBACK_DAYS)
    pack = build_tod_volume_averages(
        long_bars,
        session=session,
        lookback_days=RVOL_LOOKBACK_DAYS,
        min_days=RVOL_MIN_DAYS,
        prior_dates=priors,
    )
    pack["_bars"] = long_bars
    pack["_built_at"] = datetime.now(IST).isoformat()
    _tod_mem[tod_key] = pack
    return pack, long_bars, True


def resolve_candle_run(
    instrument_key: str,
    *,
    session: date,
    now: Optional[datetime] = None,
    force: bool = False,
    max_wait: float = _PER_FETCH_MAX_WAIT,
) -> Dict[str, Any]:
    """Return streak + RVOL metrics for one futures key (cached per 15m bucket)."""
    empty = _empty_metrics()
    ik = (instrument_key or "").strip()
    if not ik:
        return empty
    t = _now_ist(now)
    cache_key = (ik, _bucket_key(t))
    if not force:
        hit = _mem.get(cache_key)
        if hit is not None:
            return hit

    tod_pack, long_bars, fetched_long = _ensure_tod_pack(ik, session=session, max_wait=max_wait)
    # Prefer a short refresh for the latest completed bars when TOD cache already exists.
    if fetched_long:
        bars_src = long_bars
    else:
        short = _fetch_15m(ik, days_back=_STREAK_DAYS_BACK, max_wait=max_wait)
        bars_src = short if short else long_bars

    # Streak + RVOL both use last completed 15m slot only (drop forming bar).
    completed = completed_session_15m(bars_src, session=session, now=t)
    metrics = _metrics_from_bars(
        completed,
        completed,
        session=session,
        tod_pack=tod_pack,
        instrument_key=ik,
    )
    _mem[cache_key] = metrics
    _last_by_ik[ik] = metrics
    return metrics


def enrich_rows_with_candle_runs(
    rows: Iterable[Dict[str, Any]],
    *,
    session: date,
    now: Optional[datetime] = None,
    budget_sec: float = _ENRICH_BUDGET_SEC,
    max_fetches: int = _MAX_NETWORK_FETCHES,
) -> int:
    """
    Attach candle_run_* and rvol_* to each row that has an instrument_key.

    Best-effort: hard wall-clock budget and fetch cap so Upstox RL never blocks
    the AF publish path. Dedupes by instrument_key (caller should pass
    interleaved gainers+losers). On budget/cap skip, reuses last successful
    metrics for that key when available. Returns network fetches attempted.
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
    stale_hits = 0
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
                by_key[ik] = _stale_metrics(ik)
                if ik in _last_by_ik:
                    stale_hits += 1
                continue
            if fetched >= fetch_cap:
                skipped += 1
                by_key[ik] = _stale_metrics(ik)
                if ik in _last_by_ik:
                    stale_hits += 1
                continue
            try:
                metrics = resolve_candle_run(ik, session=session, now=t)
            except Exception:
                logger.debug(
                    "active_futures candle-run resolve failed %s",
                    ik,
                    exc_info=True,
                )
                metrics = _stale_metrics(ik)
            by_key[ik] = metrics
            fetched += 1
            if time.monotonic() >= deadline:
                timed_out = True
            elif _SLEEP_SEC > 0:
                time.sleep(_SLEEP_SEC)

        for row in material:
            ik = str(row.get("instrument_key") or "").strip()
            metrics = by_key.get(ik) if ik else None
            apply_candle_run(
                row,
                {
                    "color": (metrics or {}).get("color"),
                    "count": (metrics or {}).get("count") or 0,
                    "label": (metrics or {}).get("label"),
                },
            )
            apply_rvol(row, metrics)
            sym = str(row.get("symbol") or "").upper()
            if sym == "RBLBANK" and metrics:
                logger.info(
                    "active_futures rvol debug symbol=%s ik=%s tod=%s slot_vol=%s "
                    "avg_vol=%s days=%s rvol=%s day_vol=%s",
                    sym,
                    ik,
                    metrics.get("rvol_tod"),
                    metrics.get("rvol_slot_volume"),
                    metrics.get("rvol_avg_volume"),
                    metrics.get("rvol_days"),
                    metrics.get("rvol"),
                    metrics.get("day_volume"),
                )
    except Exception:
        logger.warning("active_futures candle-run enrich failed", exc_info=True)
        return fetched

    elapsed = time.monotonic() - started
    if timed_out or skipped:
        logger.info(
            "active_futures candle-run enrich partial keys=%s fetches=%s skipped=%s "
            "stale_hits=%s timed_out=%s budget=%.1fs elapsed≈%.1fs",
            len(keys),
            fetched,
            skipped,
            stale_hits,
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
