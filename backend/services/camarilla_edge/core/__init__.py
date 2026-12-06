"""Shared Camarilla Edge core — authoritative production rules (matches backtest).

Imports are lazy so production can load the package without optional deps
(openalgo) until indicators/engine are actually used.
"""

from __future__ import annotations

from typing import Any

from backend.services.camarilla_edge.core.config import Config, pine_chart_config
from backend.services.camarilla_edge.core.levels import (
    LEVEL_COLUMNS,
    attach_previous_day_levels,
    breakout_band_limit,
    camarilla_levels,
    close_inside_breakout_band,
    levels_for_sessions,
    reversal_band,
    session_ohlc,
)

__all__ = [
    "Config",
    "pine_chart_config",
    "Trade",
    "Cancelled",
    "LiveState",
    "run_backtest",
    "simulate",
    "simulate_live",
    "prepare",
    "add_indicators",
    "filter_session",
    "camarilla_levels",
    "breakout_band_limit",
    "close_inside_breakout_band",
    "reversal_band",
    "attach_previous_day_levels",
    "session_ohlc",
    "levels_for_sessions",
    "LEVEL_COLUMNS",
]


def __getattr__(name: str) -> Any:
    if name in {"Trade", "Cancelled", "LiveState", "run_backtest", "simulate", "simulate_live"}:
        from backend.services.camarilla_edge.core import engine as _engine

        return getattr(_engine, name)
    if name in {"prepare", "add_indicators", "filter_session"}:
        from backend.services.camarilla_edge.core import indicators as _indicators

        return getattr(_indicators, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
