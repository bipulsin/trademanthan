"""Level maths, the 30 percent breakout band, the 15:10 cutoff, and lookahead."""

from __future__ import annotations

from datetime import date

import numpy as np
import pandas as pd
import pytest

from config import Config
from engine import run_backtest, simulate
from indicators import prepare
from levels import (
    breakout_band_limit,
    camarilla_levels,
    close_inside_breakout_band,
    session_ohlc,
)


def test_camarilla_levels_match_the_pine_formulas():
    levels = camarilla_levels(110, 90, 100)
    span = 20
    assert levels["h3"] == pytest.approx(100 + span * 1.1 / 4)
    assert levels["h4"] == pytest.approx(100 + span * 1.1 / 2)
    assert levels["l3"] == pytest.approx(100 - span * 1.1 / 4)
    assert levels["l4"] == pytest.approx(100 - span * 1.1 / 2)
    h5 = (110 / 90) * 100
    assert levels["h5"] == pytest.approx(h5)
    assert levels["l5"] == pytest.approx(200 - h5)
    assert all(np.isnan(value) for value in camarilla_levels(100, 100, 100).values())


def test_breakout_trigger_must_close_inside_the_30_percent_band():
    h4, h5, l4, l5 = 111.0, 122.222222, 89.0, 77.777778
    lower, upper = breakout_band_limit(1, h4, h5, l4, l5, 30)
    assert lower == pytest.approx(h4)
    assert upper == pytest.approx(h4 + 0.30 * (h5 - h4))
    assert close_inside_breakout_band(1, upper, h4, h5, l4, l5, 30)
    assert not close_inside_breakout_band(1, upper + 0.01, h4, h5, l4, l5, 30)
    assert not close_inside_breakout_band(1, h4 - 0.01, h4, h5, l4, l5, 30)
    short_lower, short_upper = breakout_band_limit(-1, h4, h5, l4, l5, 30)
    assert short_upper == pytest.approx(l4)
    assert short_lower == pytest.approx(l4 - 0.30 * (l4 - l5))
    assert close_inside_breakout_band(-1, short_lower, h4, h5, l4, l5, 30)
    assert not close_inside_breakout_band(-1, short_lower - 0.01, h4, h5, l4, l5, 30)


def test_open_trade_is_forced_out_at_the_1510_cutoff_and_not_before():
    bars = _reversal_book()
    trades, cancelled, prepared = run_backtest(
        bars, Config(slippage_points=0, brokerage_per_order=0, statutory_fee_rate=0),
        symbol="TEST", contract="TEST", lot_size=1,
    )
    assert len(trades) == 1
    trade = trades[0]
    assert trade.setup == "bull_rejection_l3"
    assert _clock(trade.exit_time) == "15:10"
    assert trade.exit_reason == "time"
    assert _clock(trade.entry_time) < "15:10"
    # A signal is not allowed on the cutoff bar, so nothing is left pending into it.
    assert all(_clock(item.signal_time) < "15:10" for item in cancelled)
    cutoff_bars = prepared.between_time("15:05", "15:05")
    assert len(cutoff_bars) == 2


def test_stop_is_filled_before_target_when_the_same_candle_touches_both():
    bars = _reversal_book()
    prepared = prepare(bars, Config())
    # Widen the day-2 afternoon so one candle trades through both L4 and H3.
    afternoon = prepared.index.date == prepared.index.date.max()
    late = afternoon & (prepared.index.hour >= 14)
    prepared.loc[late, "high"] = 120
    prepared.loc[late, "low"] = 80
    trades, _ = simulate(prepared, Config(slippage_points=0, brokerage_per_order=0, statutory_fee_rate=0), symbol="TEST", contract="TEST", lot_size=1)
    assert len(trades) == 1
    assert trades[0].exit_reason == "sl"
    assert trades[0].exit_price == pytest.approx(trades[0].stop)


def test_levels_and_signals_do_not_use_future_bars():
    book = pd.concat([_reversal_book(), _session(date(2026, 12, 3), close=97, high=98, low=96)])
    cfg = Config(slippage_points=0, brokerage_per_order=0, statutory_fee_rate=0)
    before, _, prepared_before = run_backtest(book, cfg, symbol="TEST", contract="TEST", lot_size=1)
    spiked = book.copy()
    future = date(2026, 12, 3)
    spiked.loc[spiked.index.date == future, "high"] = 500
    after, _, prepared_after = run_backtest(spiked, cfg, symbol="TEST", contract="TEST", lot_size=1)

    trade_day = date(2026, 12, 2)
    before_levels = prepared_before.loc[prepared_before.index.date == trade_day, ["h3", "h4", "h5", "l3", "l4", "l5"]].iloc[0]
    after_levels = prepared_after.loc[prepared_after.index.date == trade_day, ["h3", "h4", "h5", "l3", "l4", "l5"]].iloc[0]
    assert before_levels.to_dict() == pytest.approx(after_levels.to_dict())

    day_one = session_ohlc(prepared_before.loc[prepared_before.index.date == date(2026, 12, 1)])
    expected = camarilla_levels(day_one["high"].iloc[0], day_one["low"].iloc[0], day_one["close"].iloc[0])
    assert before_levels["h5"] == pytest.approx(expected["h5"])
    future_levels = prepared_after.loc[prepared_after.index.date == future, "h5"].iloc[0]
    day_two = session_ohlc(prepared_before.loc[prepared_before.index.date == trade_day])
    expected_future = camarilla_levels(day_two["high"].iloc[0], day_two["low"].iloc[0], day_two["close"].iloc[0])
    leaked = camarilla_levels(500, 96, 97)["h5"]
    assert future_levels == pytest.approx(expected_future["h5"])
    assert future_levels == pytest.approx(prepared_before.loc[prepared_before.index.date == future, "h5"].iloc[0])
    assert future_levels != pytest.approx(leaked)

    def fingerprints(trades):
        return [
            (trade.entry_time.isoformat(), trade.exit_reason, round(trade.entry_price, 4))
            for trade in trades
            if pd.Timestamp(trade.entry_time).tz_convert("Asia/Kolkata").date() == trade_day
        ]

    assert fingerprints(before) == fingerprints(after)
    assert fingerprints(before)


def test_breakout_stays_pending_until_price_breaks_the_signal_close_inside_the_band():
    bars = _breakout_book()
    trades, cancelled, _ = run_backtest(
        bars,
        Config(slippage_points=0, brokerage_per_order=0, statutory_fee_rate=0, breakout_band_pct=30),
        symbol="TEST",
        contract="TEST",
        lot_size=1,
    )
    assert len(trades) == 1
    trade = trades[0]
    assert trade.setup == "bull_breakout_h4"
    assert trade.entry_price == pytest.approx(113.2)
    assert _clock(trade.signal_time) == "11:00"
    assert _clock(trade.entry_time) == "11:15"
    assert all(item.reason != "not_triggered" or _clock(item.signal_time) != "11:00" for item in cancelled)


def test_adanigreen_chart_breakthroughs_from_cached_futures():
    """1 Dec 09:30 bearish breakthrough, and the 4 Dec 10:15 L4 candle."""
    from config import pine_chart_config
    from data import cache_path

    path = cache_path("ADANIGREEN29DEC26FUT")
    if not path.exists():
        pytest.skip("ADANIGREEN futures cache is not present")
    bars = pd.read_parquet(path)
    costs = dict(slippage_points=0, brokerage_per_order=0, statutory_fee_rate=0)
    user_trades, _, _ = run_backtest(
        bars, Config(**costs), symbol="ADANIGREEN", contract="ADANIGREEN29DEC26FUT", lot_size=600
    )
    chart_trades, chart_cancelled, _ = run_backtest(
        bars,
        pine_chart_config(**costs),
        symbol="ADANIGREEN",
        contract="ADANIGREEN29DEC26FUT",
        lot_size=600,
    )
    morning = [trade for trade in user_trades if _when(trade.signal_time) == ("2026-12-01", "09:30")]
    assert len(morning) == 1
    assert morning[0].setup == "bear_breakout_l4"
    assert _when(morning[0].entry_time) == ("2026-12-01", "09:40")
    assert _when(morning[0].exit_time) == ("2026-12-01", "09:55")
    assert morning[0].exit_reason == "tp"
    assert morning[0].entry_price == pytest.approx(1243.10)
    assert any(_when(trade.signal_time) == ("2026-12-01", "09:30") for trade in chart_trades)

    filled = [trade for trade in user_trades if _when(trade.signal_time) == ("2026-12-04", "10:00")]
    assert len(filled) == 1
    assert filled[0].setup == "bear_breakout_l4"
    assert _when(filled[0].entry_time) == ("2026-12-04", "10:10")
    assert filled[0].exit_reason == "tp"
    assert not any(_when(trade.signal_time) == ("2026-12-04", "10:15") for trade in user_trades)
    assert not any(_when(trade.signal_time) == ("2026-12-04", "10:15") for trade in chart_trades)
    dec4_pending = [
        item
        for item in chart_cancelled
        if item.setup == "bear_breakout_l4" and _when(item.signal_time)[0] == "2026-12-04"
    ]
    assert dec4_pending[-1].reason == "cutoff"


def _when(stamp):
    stamp = pd.Timestamp(stamp)
    if stamp.tzinfo is not None:
        stamp = stamp.tz_convert("Asia/Kolkata")
    return stamp.strftime("%Y-%m-%d"), stamp.strftime("%H:%M")


def _reversal_book() -> pd.DataFrame:
    """Day 1 builds the prior range. Day 2 reclaims L3 while EMA slope is up, then drifts to the cutoff."""
    day1 = _session(date(2026, 12, 1), close=90, high=110, low=90)
    day1.iloc[-1, day1.columns.get_loc("close")] = 100
    day2_close = np.full(75, 96.0)
    day2_close[:40] = np.linspace(92.0, 97.2, 40)
    signal = 40  # 09:15 + 40*5min = 12:35
    # Place the reclaim at 12:35 so the morning ramp has lifted EMA and VWAP under the close.
    bars = _session(date(2026, 12, 2), close=96, high=98, low=95)
    bars["close"] = day2_close
    bars["open"] = day2_close
    bars["high"] = np.maximum(day2_close, 98)
    bars["low"] = np.minimum(day2_close, 95)
    bars.iloc[signal, bars.columns.get_loc("open")] = 96.0
    bars.iloc[signal, bars.columns.get_loc("high")] = 98.4
    bars.iloc[signal, bars.columns.get_loc("low")] = 94.0
    bars.iloc[signal, bars.columns.get_loc("close")] = 98.2
    return pd.concat([day1, bars])


def _breakout_book() -> pd.DataFrame:
    day1 = _session(date(2026, 12, 1), close=90, high=110, low=90)
    day1.iloc[-1, day1.columns.get_loc("close")] = 100
    # H4 is 111. Morning trades under it with a rising EMA, then a green break, a band miss, then a valid trigger.
    bars = _session(date(2026, 12, 2), close=108, high=109, low=107)
    ramp = np.linspace(104, 109.5, 22)
    bars.iloc[:22, bars.columns.get_loc("close")] = ramp
    bars.iloc[:22, bars.columns.get_loc("open")] = ramp
    bars.iloc[:22, bars.columns.get_loc("high")] = ramp + 0.4
    bars.iloc[:22, bars.columns.get_loc("low")] = ramp - 0.4
    signal = 21  # 11:00 open, close 11:05
    bars.iloc[signal, bars.columns.get_loc("open")] = 110.0
    bars.iloc[signal, bars.columns.get_loc("high")] = 112.4
    bars.iloc[signal, bars.columns.get_loc("low")] = 109.8
    bars.iloc[signal, bars.columns.get_loc("close")] = 112.0
    miss = 22  # 11:05. Breaks 112, but the close is outside the 30% band.
    bars.iloc[miss, bars.columns.get_loc("open")] = 112.2
    bars.iloc[miss, bars.columns.get_loc("high")] = 116.0
    bars.iloc[miss, bars.columns.get_loc("low")] = 112.0
    bars.iloc[miss, bars.columns.get_loc("close")] = 115.5
    trigger = 23  # 11:10 open, close 11:15. Close sits inside the 30% band.
    bars.iloc[trigger, bars.columns.get_loc("open")] = 113.0
    bars.iloc[trigger, bars.columns.get_loc("high")] = 113.8
    bars.iloc[trigger, bars.columns.get_loc("low")] = 112.4
    bars.iloc[trigger, bars.columns.get_loc("close")] = 113.2
    return pd.concat([day1, bars])


def _session(day, close, high, low, volume=1_000.0) -> pd.DataFrame:
    start = pd.Timestamp(day).tz_localize("Asia/Kolkata") + pd.Timedelta(hours=9, minutes=15)
    index = pd.date_range(start, periods=75, freq="5min")
    frame = pd.DataFrame(
        {
            "open": float(close),
            "high": float(high),
            "low": float(low),
            "close": float(close),
            "volume": float(volume),
        },
        index=index,
    )
    return frame.astype(float)


def _clock(stamp) -> str:
    stamp = pd.Timestamp(stamp)
    if stamp.tzinfo is not None:
        stamp = stamp.tz_convert("Asia/Kolkata")
    return stamp.strftime("%H:%M")
