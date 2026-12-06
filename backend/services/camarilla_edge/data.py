"""5-minute futures candles for Camarilla Edge (completed bars only)."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Sequence

import pandas as pd
import pytz

from backend.services.camarilla_edge.config import BAR_MINUTES, CANDLE_DAYS_BACK

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")


def _upstox():
    from backend.config import settings
    from backend.services.upstox_service import UpstoxService

    return UpstoxService(settings.UPSTOX_API_KEY, settings.UPSTOX_API_SECRET)


def _parse_ts(ts: Any) -> Optional[datetime]:
    from backend.services.upstox_service import _parse_ts_to_aware_ist

    return _parse_ts_to_aware_ist(ts)


def sort_candles(candles: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    rows = [c for c in (candles or []) if isinstance(c, dict)]
    rows.sort(key=lambda c: _parse_ts(c.get("timestamp")) or datetime.min.replace(tzinfo=IST))
    return rows


def drop_forming_candle(
    candles: Sequence[Dict[str, Any]],
    interval_minutes: int = BAR_MINUTES,
    *,
    now: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    rows = sort_candles(candles)
    if not rows or interval_minutes <= 0:
        return rows
    last = rows[-1]
    ts = _parse_ts(last.get("timestamp"))
    if ts is None:
        return rows
    end = ts + timedelta(minutes=int(interval_minutes))
    asof = now or datetime.now(IST)
    if asof.tzinfo is None:
        asof = IST.localize(asof)
    else:
        asof = asof.astimezone(IST)
    if end > asof:
        return rows[:-1]
    return rows


def candles_to_frame(candles: Sequence[Dict[str, Any]]) -> pd.DataFrame:
    rows = []
    for c in sort_candles(candles):
        ts = _parse_ts(c.get("timestamp"))
        if ts is None:
            continue
        try:
            rows.append(
                {
                    "timestamp": ts,
                    "open": float(c["open"]),
                    "high": float(c["high"]),
                    "low": float(c["low"]),
                    "close": float(c["close"]),
                    "volume": float(c.get("volume") or 0.0),
                }
            )
        except (KeyError, TypeError, ValueError):
            continue
    if not rows:
        return pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
    frame = pd.DataFrame(rows).set_index("timestamp").sort_index()
    frame = frame[~frame.index.duplicated(keep="first")]
    return frame


def fetch_futures_5m(
    instrument_key: str,
    *,
    days_back: int = CANDLE_DAYS_BACK,
    now: Optional[datetime] = None,
) -> pd.DataFrame:
    ik = (instrument_key or "").strip()
    if not ik:
        return pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
    try:
        from backend.services.upstox_rate_limiter import scheduled_candle_worker

        with scheduled_candle_worker():
            raw = _upstox().get_historical_candles_by_instrument_key(
                ik, interval="minutes/5", days_back=int(days_back)
            )
        closed = drop_forming_candle(raw or [], BAR_MINUTES, now=now)
        return candles_to_frame(closed)
    except Exception as exc:
        logger.info("camarilla_edge 5m fetch failed %s: %s", ik, exc)
        return pd.DataFrame(columns=["open", "high", "low", "close", "volume"])


def load_parquet(path: str) -> pd.DataFrame:
    frame = pd.read_parquet(path)
    if not isinstance(frame.index, pd.DatetimeIndex):
        if "timestamp" in frame.columns:
            frame = frame.set_index(pd.to_datetime(frame["timestamp"]))
        else:
            frame.index = pd.to_datetime(frame.index)
    if frame.index.tz is None:
        frame.index = frame.index.tz_localize("Asia/Kolkata")
    else:
        frame.index = frame.index.tz_convert("Asia/Kolkata")
    cols = ["open", "high", "low", "close", "volume"]
    for c in cols:
        if c not in frame.columns:
            raise ValueError(f"parquet missing {c}")
    return frame[cols].sort_index()
