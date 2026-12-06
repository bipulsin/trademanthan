"""Previous-session Camarilla levels from futures bars only.

Formulas are the ones in TWCTO Camarilla Edge V10:

    range = previous high - previous low
    H3 = close + range * 1.1 / 4
    H4 = close + range * 1.1 / 2
    L3 = close - range * 1.1 / 4
    L4 = close - range * 1.1 / 2
    H5 = (high / low) * close
    L5 = 2 * close - H5
"""

from __future__ import annotations

from typing import Mapping

import numpy as np
import pandas as pd

LEVEL_COLUMNS = ("h3", "h4", "h5", "l3", "l4", "l5")


def camarilla_levels(prev_high: float, prev_low: float, prev_close: float) -> dict[str, float]:
    """Return H3, H4, H5, L3, L4 and L5 for one completed session."""
    high = float(prev_high)
    low = float(prev_low)
    close = float(prev_close)
    if not np.isfinite([high, low, close]).all():
        return {name: np.nan for name in LEVEL_COLUMNS}
    if low <= 0 or high < low:
        return {name: np.nan for name in LEVEL_COLUMNS}
    span = high - low
    if span <= 0:
        return {name: np.nan for name in LEVEL_COLUMNS}
    h5 = (high / low) * close
    return {
        "h3": close + span * 1.1 / 4.0,
        "h4": close + span * 1.1 / 2.0,
        "h5": h5,
        "l3": close - span * 1.1 / 4.0,
        "l4": close - span * 1.1 / 2.0,
        "l5": 2.0 * close - h5,
    }


def reversal_band(l3: float, h3: float, band_pct: float) -> float:
    """Width of the L3/H3 close band. 40 percent is the reversal default."""
    return (float(h3) - float(l3)) * float(band_pct) / 100.0


def breakout_band_limit(
    direction: int,
    h4: float,
    h5: float,
    l4: float,
    l5: float,
    band_pct: float,
) -> tuple[float, float]:
    """Inclusive close window for a breakout trigger candle.

    Long window is H4 to H4 plus `band_pct` of (H5-H4).
    Short window is L4 minus `band_pct` of (L4-L5) to L4.
    """
    pct = float(band_pct) / 100.0
    if direction == 1:
        upper = float(h4) + (float(h5) - float(h4)) * pct
        return float(h4), upper
    lower = float(l4) - (float(l4) - float(l5)) * pct
    return lower, float(l4)


def close_inside_breakout_band(
    direction: int,
    close: float,
    h4: float,
    h5: float,
    l4: float,
    l5: float,
    band_pct: float,
) -> bool:
    if not np.isfinite(close):
        return False
    lower, upper = breakout_band_limit(direction, h4, h5, l4, l5, band_pct)
    if not np.isfinite([lower, upper]).all() or lower > upper:
        return False
    return lower <= float(close) <= upper


def session_ohlc(bars: pd.DataFrame) -> pd.DataFrame:
    """One row per session date. The frame index must already be session bars."""
    if bars.empty:
        return pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
    grouped = bars.groupby(bars.index.date, sort=True)
    daily = grouped.agg(
        open=("open", "first"),
        high=("high", "max"),
        low=("low", "min"),
        close=("close", "last"),
        volume=("volume", "sum"),
    )
    daily.index = pd.Index(list(daily.index), name="session")
    return daily


def attach_previous_day_levels(bars: pd.DataFrame) -> pd.DataFrame:
    """Map the previous completed session's levels onto each bar.

    The current session never contributes to its own levels, so a bar cannot
    see that session's final high, low, or close.
    """
    out = bars.copy()
    found = levels_for_sessions(session_ohlc(out))
    blank = {name: np.nan for name in LEVEL_COLUMNS}
    dates = list(out.index.date)
    for column in LEVEL_COLUMNS:
        out[column] = [found.get(day, blank)[column] for day in dates]
    return out


def levels_for_sessions(daily: pd.DataFrame) -> Mapping[object, dict[str, float]]:
    """Levels that apply on each session, keyed by that session's date."""
    prev = daily.shift(1)
    found = {}
    for session, row in prev.iterrows():
        found[session] = camarilla_levels(row["high"], row["low"], row["close"])
    return found
