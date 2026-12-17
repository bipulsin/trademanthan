"""Batch Upstox quotes for current-month stock futures (server-side credentials)."""

from __future__ import annotations

import logging
import time
from datetime import date
from typing import Any, Dict, List, Optional, Tuple

from backend.services.upstox_service import _parse_ts_to_aware_ist, upstox_service

logger = logging.getLogger(__name__)

_CHUNK = 100
_CHUNK_PAUSE_SEC = 0.4
_CHUNK_RETRIES = 6


def _open_and_ltp(snap: Dict[str, Any]) -> Tuple[Optional[float], Optional[float]]:
    ohlc = snap.get("ohlc") if isinstance(snap.get("ohlc"), dict) else {}
    try:
        op = float(ohlc.get("open") or snap.get("open") or 0)
    except (TypeError, ValueError):
        op = 0.0
    ltp = None
    try:
        lp = snap.get("last_price")
        if lp is not None and float(lp) > 0:
            ltp = float(lp)
    except (TypeError, ValueError):
        ltp = None
    if ltp is None:
        try:
            cl = float(ohlc.get("close") or 0)
            if cl > 0:
                ltp = cl
        except (TypeError, ValueError):
            pass
    open_px = op if op > 0 else None
    return open_px, ltp


def _ensure_token(ux: Any) -> None:
    if ux and not getattr(ux, "access_token", None):
        try:
            ux.reload_token_from_storage()
        except Exception:
            logger.debug("active_futures token reload skipped", exc_info=True)


def _quote_chunk(ux: Any, chunk: List[str]) -> Dict[str, Dict[str, Any]]:
    last_err: Optional[Exception] = None
    for attempt in range(_CHUNK_RETRIES):
        try:
            snaps = ux.get_market_quote_snapshots_batch(
                chunk, max_per_request=_CHUNK, request_timeout=20, max_retries=3
            ) or {}
        except Exception as exc:
            last_err = exc
            snaps = {}
        parsed: Dict[str, Dict[str, Any]] = {}
        for ik in chunk:
            snap = None
            try:
                snap = ux.snapshot_for_requested_key(snaps, ik)
            except Exception:
                snap = snaps.get(ik) if isinstance(snaps, dict) else None
            if not isinstance(snap, dict):
                continue
            open_px, ltp = _open_and_ltp(snap)
            if open_px is None or ltp is None:
                continue
            parsed[ik] = {"open": open_px, "ltp": ltp, "source": "quote"}
        if parsed:
            return parsed
        wait = min(12.0, 1.5 * (2 ** attempt))
        logger.warning(
            "active_futures quote chunk empty attempt=%s/%s wait=%.1fs err=%s",
            attempt + 1,
            _CHUNK_RETRIES,
            wait,
            last_err,
        )
        time.sleep(wait)
    return {}


def _candle_to_quote(c: Dict[str, Any], *, bar_date: str) -> Optional[Dict[str, Any]]:
    try:
        op = float(c.get("open") or 0)
        cl = float(c.get("close") or 0)
    except (TypeError, ValueError):
        return None
    if op <= 0 or cl <= 0:
        return None
    return {"open": op, "ltp": cl, "source": "daily_candle", "bar_date": bar_date}


def _candle_fallback(
    ux: Any,
    instrument_key: str,
    *,
    session: Optional[date] = None,
) -> Optional[Dict[str, Any]]:
    """Daily futures bar → open + close as LTP.

    When *session* is set, prefer that calendar day's bar (prior-session rebuild).
    Otherwise use the latest available daily bar.
    """
    try:
        raw = ux.get_historical_candles_by_instrument_key(
            instrument_key,
            interval="days/1",
            days_back=15,
            range_end_date=session,
        ) or []
    except Exception:
        logger.debug("active_futures candle fallback failed %s", instrument_key, exc_info=True)
        return None
    wanted = session.isoformat() if session else None
    best = None
    best_day = ""
    exact = None
    for c in raw:
        ts = _parse_ts_to_aware_ist(c.get("timestamp"))
        if ts is None:
            continue
        day = ts.date().isoformat()
        if wanted and day == wanted:
            exact = c
            break
        if day >= best_day:
            best_day = day
            best = c
    if wanted and exact is not None:
        return _candle_to_quote(exact, bar_date=wanted)
    if wanted:
        # Exact session bar missing — do not silently use another day.
        return None
    if not best:
        return None
    return _candle_to_quote(best, bar_date=best_day)


def fetch_session_day_quotes(
    instrument_keys: List[str],
    session: date,
) -> Dict[str, Dict[str, Any]]:
    """Rebuild open/LTP from that session's completed daily futures candles (no live quotes)."""
    keys = [k for k in instrument_keys if k]
    if not keys:
        return {}
    ux = upstox_service
    _ensure_token(ux)
    if not ux:
        raise RuntimeError("Upstox service unavailable")
    out: Dict[str, Dict[str, Any]] = {}
    for ik in keys:
        fb = _candle_fallback(ux, ik, session=session)
        if fb:
            out[ik] = fb
        time.sleep(0.05)
    if not out:
        raise RuntimeError(f"no daily candles for session {session.isoformat()}")
    return out


def fetch_futures_quotes(instrument_keys: List[str]) -> Dict[str, Dict[str, Any]]:
    """
    Batch quotes keyed by requested instrument_key.
    Each value: {open, ltp}. Missing / zero open keys are omitted.
    Falls back to the latest daily futures candle when quotes are rate-limited.
    """
    keys = [k for k in instrument_keys if k]
    if not keys:
        return {}
    ux = upstox_service
    _ensure_token(ux)
    if not ux:
        raise RuntimeError("Upstox service unavailable")

    out: Dict[str, Dict[str, Any]] = {}
    for i in range(0, len(keys), _CHUNK):
        chunk = keys[i : i + _CHUNK]
        parsed = _quote_chunk(ux, chunk)
        out.update(parsed)
        if i + _CHUNK < len(keys):
            time.sleep(_CHUNK_PAUSE_SEC)

    missing = [k for k in keys if k not in out]
    if missing:
        logger.warning("active_futures quote fallback to daily candles for %s keys", len(missing))
        for ik in missing:
            fb = _candle_fallback(ux, ik)
            if fb:
                out[ik] = fb
            time.sleep(0.05)

    if not out:
        raise RuntimeError("Upstox batch quotes failed")
    return out
