"""Session VWAP, EMA21 and ATR14 on futures bars.

Prefers OpenAlgo ta when installed. Falls back to pandas/numpy equivalents so
production Docker (no openalgo) can still scan with the same formulas.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from backend.services.camarilla_edge.core.config import Config
from backend.services.camarilla_edge.core.levels import attach_previous_day_levels

try:
    from openalgo import ta as _oa_ta
except Exception:  # pragma: no cover - optional dependency
    _oa_ta = None


def filter_session(bars: pd.DataFrame, cfg: Config) -> pd.DataFrame:
    """Keep regular-session futures bars and stamp them by bar open, in IST."""
    frame = _normalize_ohlcv(bars)
    minutes = frame.index.hour * 60 + frame.index.minute
    stamp = _infer_stamp(minutes)
    if stamp == "close":
        frame.index = frame.index - pd.Timedelta(minutes=cfg.bar_minutes)
        minutes = frame.index.hour * 60 + frame.index.minute
    mask = (minutes >= cfg.session_open_minute) & (minutes <= cfg.session_last_open_minute)
    kept = frame.loc[mask].sort_index()
    kept = kept[~kept.index.duplicated(keep="first")]
    return kept


def _normalize_ohlcv(bars: pd.DataFrame) -> pd.DataFrame:
    frame = bars.copy()
    frame.columns = [str(column).strip().lower() for column in frame.columns]
    required = ("open", "high", "low", "close", "volume")
    missing = [name for name in required if name not in frame.columns]
    if missing:
        raise ValueError(f"OHLCV frame is missing {missing}")
    if not isinstance(frame.index, pd.DatetimeIndex):
        if "timestamp" in frame.columns:
            frame.index = pd.to_datetime(frame["timestamp"])
        else:
            frame.index = pd.to_datetime(frame.index)
    if frame.index.tz is None:
        frame.index = frame.index.tz_localize("Asia/Kolkata")
    else:
        frame.index = frame.index.tz_convert("Asia/Kolkata")
    frame = frame.sort_index()
    for name in required:
        frame[name] = pd.to_numeric(frame[name], errors="coerce")
    frame = frame.dropna(subset=["open", "high", "low", "close"])
    frame["volume"] = frame["volume"].fillna(0.0).clip(lower=0.0)
    return frame[list(required)]


def _infer_stamp(minutes: np.ndarray) -> str:
    """Broker 5-minute stamps are either the bar open (09:15) or the bar close (09:20)."""
    has_open = np.any(minutes == 9 * 60 + 15)
    has_first_close = np.any(minutes == 9 * 60 + 20)
    if has_open:
        return "open"
    if has_first_close:
        return "close"
    return "open"


def session_vwap(bars: pd.DataFrame) -> pd.Series:
    """hlc3 volume-weighted average, reset at the first bar of each session."""
    typical = (bars["high"] + bars["low"] + bars["close"]) / 3.0
    volume = bars["volume"].astype(float)
    weighted = typical * volume
    day = pd.Series(bars.index.date, index=bars.index)
    numerator = weighted.groupby(day).cumsum()
    denominator = volume.groupby(day).cumsum().replace(0.0, np.nan)
    fallback = typical.groupby(day).cumsum() / day.groupby(day).cumcount().add(1)
    return (numerator / denominator).fillna(fallback)


def _as_series(values, index: pd.Index) -> pd.Series:
    array = np.asarray(values, dtype=float).reshape(-1)
    if len(array) != len(index):
        raise ValueError(f"indicator length {len(array)} does not match {len(index)} bars")
    return pd.Series(array, index=index)


def _ema(series: pd.Series, length: int) -> pd.Series:
    return series.astype(float).ewm(span=int(length), adjust=False).mean()


def _atr(high: pd.Series, low: pd.Series, close: pd.Series, length: int) -> pd.Series:
    prev_close = close.shift(1)
    tr = pd.concat(
        [
            (high - low).abs(),
            (high - prev_close).abs(),
            (low - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    return tr.ewm(alpha=1.0 / float(length), adjust=False).mean()


def add_indicators(bars: pd.DataFrame, cfg: Config) -> pd.DataFrame:
    """Attach VWAP, EMA21, EMA slope, ATR14 and previous-day Camarilla levels."""
    out = bars.copy()
    if _oa_ta is not None:
        try:
            out["ema21"] = _as_series(_oa_ta.ema(out["close"], cfg.ema_len), out.index)
            out["atr14"] = _as_series(
                _oa_ta.atr(out["high"], out["low"], out["close"], cfg.atr_len),
                out.index,
            )
        except Exception:
            out["ema21"] = _ema(out["close"], cfg.ema_len)
            out["atr14"] = _atr(out["high"], out["low"], out["close"], cfg.atr_len)
        try:
            vwap_values = _oa_ta.vwap(
                out["high"],
                out["low"],
                out["close"],
                out["volume"],
                anchor="Session",
                source="hlc3",
                timestamps=out.index,
            )
            out["vwap"] = _as_series(vwap_values, out.index)
        except (TypeError, ValueError, Exception):
            out["vwap"] = session_vwap(out)
    else:
        out["ema21"] = _ema(out["close"], cfg.ema_len)
        out["atr14"] = _atr(out["high"], out["low"], out["close"], cfg.atr_len)
        out["vwap"] = session_vwap(out)

    out["ema_slope"] = out["ema21"].diff()
    if not np.isfinite(out["vwap"].to_numpy(dtype=float)).any():
        out["vwap"] = session_vwap(out)
    return attach_previous_day_levels(out)


def prepare(bars: pd.DataFrame, cfg: Config) -> pd.DataFrame:
    return add_indicators(filter_session(bars, cfg), cfg)
