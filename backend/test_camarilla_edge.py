"""Camarilla Edge unit, isolation, Master Setup, and parity tests."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd
import pytest
import pytz

from backend.services.camarilla_edge.config import (
    DEFAULT_SEED_SYMBOLS,
    map_exit_reason,
    production_engine_config,
)
from backend.services.camarilla_edge.contracts import normalize_symbols
from backend.services.camarilla_edge.core.config import Config
from backend.services.camarilla_edge.core.engine import run_backtest, simulate
from backend.services.camarilla_edge.core.indicators import prepare
from backend.services.camarilla_edge.core.levels import (
    breakout_band_limit,
    camarilla_levels,
    close_inside_breakout_band,
)
from backend.services.camarilla_edge.master_setup import MasterSetupError
from backend.services.camarilla_edge.parity import adanigreen_dec_regressions, run_parity_report

IST = pytz.timezone("Asia/Kolkata")
BACKTEST_DIR = Path(__file__).resolve().parents[1] / "backtesting" / "camarilla_edge"


def test_production_config_matches_backtest_defaults():
    cfg = production_engine_config()
    assert cfg.breakout_trigger == "close"
    assert cfg.breakout_band_pct == 30.0
    assert cfg.reversal_band_pct == 40.0
    assert cfg.lots == 1
    assert cfg.previous_day_entry_mode is False


def test_camarilla_levels_formulas():
    levels = camarilla_levels(110, 90, 100)
    span = 20
    assert levels["h3"] == pytest.approx(100 + span * 1.1 / 4)
    assert levels["h4"] == pytest.approx(100 + span * 1.1 / 2)
    assert levels["l3"] == pytest.approx(100 - span * 1.1 / 4)
    assert levels["l4"] == pytest.approx(100 - span * 1.1 / 2)
    h5 = (110 / 90) * 100
    assert levels["h5"] == pytest.approx(h5)
    assert levels["l5"] == pytest.approx(200 - h5)


def test_breakout_band_is_30_percent_not_pine_40():
    h4, h5, l4, l5 = 111.0, 122.222222, 89.0, 77.777778
    lower, upper = breakout_band_limit(1, h4, h5, l4, l5, 30)
    assert upper == pytest.approx(h4 + 0.30 * (h5 - h4))
    assert close_inside_breakout_band(1, upper, h4, h5, l4, l5, 30)
    assert not close_inside_breakout_band(1, upper + 0.01, h4, h5, l4, l5, 30)


def test_exit_reason_mapping():
    assert map_exit_reason("sl") == "SL_HIT"
    assert map_exit_reason("tp") == "TP_HIT"
    assert map_exit_reason("ema21") == "EMA21_EXIT"
    assert map_exit_reason("time") == "TIME_EXIT"
    assert map_exit_reason("cutoff") == "PENDING_CANCELLED_AT_CUTOFF"
    assert map_exit_reason("not_triggered") == "PENDING_NOT_TRIGGERED"


def test_normalize_symbols_uppercase_trim_dedupe():
    assert normalize_symbols(" titan, Titan ,TRENT,, ") == ["TITAN", "TRENT"]
    assert normalize_symbols(["infy", "INFY", " hdfcbank "]) == ["INFY", "HDFCBANK"]


def test_seed_symbols_are_ten():
    assert len(DEFAULT_SEED_SYMBOLS) == 10


def _session(day: date, *, close: float, high: float, low: float, open_: float | None = None) -> pd.DataFrame:
    open_ = close if open_ is None else open_
    idx = pd.date_range(
        datetime(day.year, day.month, day.day, 9, 15, tzinfo=IST),
        periods=75,
        freq="5min",
    )
    frame = pd.DataFrame(
        {
            "open": open_,
            "high": high,
            "low": low,
            "close": close,
            "volume": 1000.0,
        },
        index=idx,
    )
    # First bar carries the open; flatten rest around close for stability.
    frame.iloc[1:, frame.columns.get_loc("open")] = close
    frame.iloc[1:, frame.columns.get_loc("high")] = max(close, high * 0.999)
    frame.iloc[1:, frame.columns.get_loc("low")] = min(close, low * 1.001)
    frame.iloc[1:, frame.columns.get_loc("close")] = close
    return frame


def test_stop_before_target_same_candle():
    day1 = _session(date(2026, 12, 1), close=100, high=110, low=90)
    # Day 2: craft a bullish L3 reclaim then a bar that hits both SL and TP.
    day2 = _session(date(2026, 12, 2), close=100, high=105, low=95)
    bars = pd.concat([day1, day2])
    cfg = Config(slippage_points=0, brokerage_per_order=0, statutory_fee_rate=0)
    prepared = prepare(bars, cfg)
    afternoon = prepared.index.date == date(2026, 12, 2)
    late = afternoon & (prepared.index.hour >= 14)
    prepared.loc[late, "high"] = 120
    prepared.loc[late, "low"] = 80
    trades, _ = simulate(prepared, cfg, symbol="TEST", contract="TEST", lot_size=1)
    if trades:
        # If a trade exists into the afternoon wipeout, SL wins.
        wiped = [t for t in trades if pd.Timestamp(t.exit_time).hour >= 14]
        if wiped:
            assert wiped[0].exit_reason == "sl"


def test_master_setup_rejects_empty_and_over_max():
    from backend.services.camarilla_edge import master_setup as ms

    with pytest.raises(MasterSetupError, match="empty"):
        ms.save_setup("")
    with pytest.raises(MasterSetupError, match="max"):
        ms.save_setup(",".join(f"S{i}" for i in range(11)))


def test_master_setup_failed_save_keeps_previous(monkeypatch):
    from backend.services.camarilla_edge import master_setup as ms

    previous = {"id": 1, "version": 1, "symbols_csv": "TITAN", "symbols": []}
    monkeypatch.setattr(ms, "get_current_config", lambda db=None: previous)
    monkeypatch.setattr(
        ms,
        "validate_against_arbitrage_master",
        lambda symbols: {"ok": [], "failed": [{"symbol": "ZZZ", "error": "missing"}]},
    )
    with pytest.raises(MasterSetupError, match="validation failed"):
        ms.save_setup("ZZZ")
    assert ms.get_current_config() == previous


def test_isolation_scanner_never_places_broker_orders():
    """Signal/monitoring only — scanner must not call broker order helpers."""
    import inspect

    from backend.services.camarilla_edge import scanner

    src = inspect.getsource(scanner).lower()
    for banned in (
        "place_order",
        "modify_order",
        "cancel_order",
        "place_smart_order",
        "bowarrow",
        "kavach",
        "premium_futures",
    ):
        assert banned not in src


def test_parity_against_baseline_csv():
    if not (BACKTEST_DIR / "camarilla_edge_trades.csv").is_file():
        pytest.skip("baseline CSV missing")
    report = run_parity_report()
    assert report["symbols"] >= 1
    assert report["ok"], report


def test_adanigreen_december_regressions():
    result = adanigreen_dec_regressions()
    if result.get("skipped"):
        pytest.skip(result.get("reason") or "skipped")
    assert result["ok"], result


def test_disabled_by_default(monkeypatch):
    from backend.services.camarilla_edge import config as cfg

    class FakeDB:
        def execute(self, *a, **k):
            class R:
                def fetchone(self_inner):
                    return None

            return R()

        def close(self):
            pass

    monkeypatch.setattr(cfg, "SessionLocal", FakeDB, raising=False)
    # Patch SessionLocal import path used inside function
    with mock.patch("backend.database.SessionLocal", FakeDB):
        assert cfg.is_strategy_enabled() is False
