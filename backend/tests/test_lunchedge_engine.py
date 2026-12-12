"""Unit tests for LunchEdge backtest engine scenarios."""

from __future__ import annotations

from datetime import date, datetime

import pytz

from backend.services.lunchedge.config import (
    DIR_BEARISH,
    DIR_BULLISH,
    EXIT_GAP_STOP,
    EXIT_SQUARE_OFF,
    EXIT_STOP,
    EXIT_TARGET,
    STATUS_EXECUTED,
    STATUS_EXPIRED,
    STATUS_MISSING_LOT,
    STATUS_MISSING_PRICE,
    STATUS_NO_BREAKOUT,
    TRADE_BTST,
    TRADE_INTRADAY,
)
from backend.services.lunchedge.engine import simulate_setup
from backend.services.lunchedge.pdf_import import parse_universe_text

IST = pytz.timezone("Asia/Kolkata")


def _bar(d: date, hh: int, mm: int, o: float, h: float, l: float, c: float, v: float = 1000):
    return {
        "timestamp": IST.localize(datetime(d.year, d.month, d.day, hh, mm)),
        "open": o,
        "high": h,
        "low": l,
        "close": c,
        "volume": v,
    }


def _session_bars(d: date, ref_h=110.0, ref_l=100.0, breakout=None, stop_hit=False, target_hit=False):
    """Build a minimal 5m-ish session with a 13:15-13:45 reference range."""
    bars = []
    # morning noise
    bars.append(_bar(d, 9, 15, 105, 106, 104, 105))
    # reference window pieces
    bars.append(_bar(d, 13, 15, 105, ref_h, ref_l, 105))
    bars.append(_bar(d, 13, 30, 105, ref_h - 1, ref_l + 1, 105))
    bars.append(_bar(d, 13, 40, 105, ref_h - 0.5, ref_l + 0.5, 105))
    # entry windows
    if breakout == "bull":
        bars.append(_bar(d, 13, 50, ref_h + 0.5, ref_h + 1, ref_h - 0.2, ref_h + 0.8))
    elif breakout == "bear":
        bars.append(_bar(d, 13, 50, ref_l - 0.5, ref_l + 0.2, ref_l - 1, ref_l - 0.8))
    else:
        bars.append(_bar(d, 13, 50, 105, (ref_h + ref_l) / 2 + 1, (ref_h + ref_l) / 2 - 1, 105))
        bars.append(_bar(d, 14, 20, 105, (ref_h + ref_l) / 2 + 1, (ref_h + ref_l) / 2 - 1, 105))

    if stop_hit and breakout == "bull":
        bars.append(_bar(d, 14, 30, ref_l + 1, ref_l + 2, ref_l - 0.5, ref_l))
    if target_hit and breakout == "bull":
        # risk ~ entry-ref_l; with RR=2 push high far above
        bars.append(_bar(d, 14, 30, ref_h + 2, ref_h + 50, ref_h + 1, ref_h + 40))
    if stop_hit and breakout == "bear":
        bars.append(_bar(d, 14, 30, ref_h - 1, ref_h + 0.5, ref_h - 2, ref_h))
    if target_hit and breakout == "bear":
        bars.append(_bar(d, 14, 30, ref_l - 2, ref_l - 1, ref_l - 50, ref_l - 40))

    # square-off bar
    bars.append(_bar(d, 15, 10, 105, 106, 104, 105.5))
    return bars


CFG = {
    "intraday_rr": 2.0,
    "btst_rr": 2.0,
    "brokerage_pct": 0.0,
    "slippage_pct": 0.0,
    "other_charges_pct": 0.0,
}


def test_bullish_entry_after_ref_high_breakout():
    d = date(2024, 1, 2)
    bars = _session_bars(d, breakout="bull")
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=100, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_EXECUTED
    assert res["trade_type"] == TRADE_INTRADAY
    assert res["entry_price"] >= res["ref_high"]


def test_bearish_entry_after_ref_low_breakdown():
    d = date(2024, 1, 2)
    bars = _session_bars(d, breakout="bear")
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BEARISH, lot_size=100, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_EXECUTED
    assert res["trade_type"] == TRADE_INTRADAY
    assert res["entry_price"] <= res["ref_low"]


def test_no_breakout_intraday_window():
    d = date(2024, 1, 2)
    nxt = date(2024, 1, 3)
    bars = _session_bars(d, breakout=None)
    # next day also no breakout
    bars += [
        _bar(nxt, 9, 20, 105, 106, 104, 105),
        _bar(nxt, 10, 0, 105, 106, 104, 105),
        _bar(nxt, 10, 45, 105, 106, 104, 105),
    ]
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=100, cfg=CFG, bars=bars
    )
    assert res["status"] in (STATUS_EXPIRED, STATUS_NO_BREAKOUT)


def test_intraday_stop_loss():
    d = date(2024, 1, 2)
    bars = _session_bars(d, breakout="bull", stop_hit=True)
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=100, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_EXECUTED
    assert res["exit_reason"] in (EXIT_STOP, EXIT_GAP_STOP)


def test_intraday_target():
    d = date(2024, 1, 2)
    bars = _session_bars(d, breakout="bull", target_hit=True)
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=100, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_EXECUTED
    assert res["exit_reason"] == EXIT_TARGET


def test_mandatory_square_off():
    d = date(2024, 1, 2)
    # Keep price above trailing SL (prior candle lows) until square-off.
    bars = [
        _bar(d, 13, 15, 105, 110, 100, 105),
        _bar(d, 13, 50, 111, 112, 110.5, 111.5),  # entry
        _bar(d, 14, 20, 111.5, 113, 111.0, 112),
        _bar(d, 15, 10, 112, 112.5, 111.2, 111.8),  # square-off bar above trail
    ]
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=100, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_EXECUTED
    assert res["exit_reason"] == EXIT_SQUARE_OFF


def test_next_day_bullish_breakout():
    d = date(2024, 1, 2)
    nxt = date(2024, 1, 3)
    bars = _session_bars(d, ref_h=110, ref_l=100, breakout=None)
    bars += [
        _bar(nxt, 9, 20, 109, 111, 108, 110.5),  # break above 110
        _bar(nxt, 10, 0, 110.5, 112, 110, 111),
        _bar(nxt, 10, 45, 111, 112, 110, 111),
    ]
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=50, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_EXECUTED
    assert res["trade_type"] == TRADE_BTST


def test_next_day_bearish_breakdown():
    d = date(2024, 1, 2)
    nxt = date(2024, 1, 3)
    bars = _session_bars(d, ref_h=110, ref_l=100, breakout=None)
    bars += [
        _bar(nxt, 9, 20, 101, 102, 99, 99.5),
        _bar(nxt, 10, 0, 99.5, 100, 98, 98.5),
        _bar(nxt, 10, 45, 98.5, 99, 97, 98),
    ]
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BEARISH, lot_size=50, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_EXECUTED
    assert res["trade_type"] == TRADE_BTST


def test_btst_stop_uses_prev_day_extreme():
    d = date(2024, 1, 2)
    nxt = date(2024, 1, 3)
    bars = _session_bars(d, ref_h=110, ref_l=100, breakout=None)
    # Initial BTST stop = prior day low (~100); trail then tightens to entry candle low.
    bars += [
        _bar(nxt, 9, 20, 111, 112, 110.5, 111.5),
        _bar(nxt, 9, 40, 111, 111.5, 99, 100),  # hits trailed stop from prior candle low
    ]
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=10, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_EXECUTED
    assert res["trade_type"] == TRADE_BTST
    assert res["initial_stop_loss"] <= 100.01
    assert res["exit_reason"] in (EXIT_STOP, EXIT_GAP_STOP)


def test_btst_target_execution():
    d = date(2024, 1, 2)
    nxt = date(2024, 1, 3)
    bars = _session_bars(d, ref_h=110, ref_l=100, breakout=None)
    bars += [
        _bar(nxt, 9, 20, 111, 112, 110.5, 111.5),
        _bar(nxt, 9, 45, 112, 200, 111, 180),
    ]
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=10, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_EXECUTED
    assert res["exit_reason"] == EXIT_TARGET


def test_btst_expiry_without_breakout():
    d = date(2024, 1, 2)
    nxt = date(2024, 1, 3)
    bars = _session_bars(d, breakout=None)
    bars += [
        _bar(nxt, 9, 20, 105, 106, 104, 105),
        _bar(nxt, 10, 0, 105, 106, 104, 105),
    ]
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=10, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_EXPIRED


def test_same_candle_sl_before_target():
    d = date(2024, 1, 2)
    bars = [
        _bar(d, 13, 15, 105, 110, 100, 105),
        _bar(d, 13, 50, 111, 111.5, 110.5, 111),  # entry
        # Trail tightens to entry-candle low 110.5; same bar hits trail + target — SL first
        _bar(d, 14, 0, 111, 200, 99, 150),
        _bar(d, 15, 10, 105, 106, 104, 105),
    ]
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=10, cfg=CFG, bars=bars
    )
    assert res["exit_reason"] == EXIT_STOP
    assert res["stop_loss"] == 110.5
    assert res["exit_price"] == 110.5


def test_gap_through_stop():
    d = date(2024, 1, 2)
    bars = [
        _bar(d, 13, 15, 105, 110, 100, 105),
        _bar(d, 13, 50, 111, 112, 110.5, 111),
        _bar(d, 14, 0, 98, 99, 97, 98),  # open below trailed stop
        _bar(d, 15, 10, 98, 99, 97, 98),
    ]
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=10, cfg=CFG, bars=bars
    )
    assert res["exit_reason"] == EXIT_GAP_STOP
    assert res["exit_price"] == 98


def test_trailing_sl_bullish_previous_candle_low():
    d = date(2024, 1, 2)
    bars = [
        _bar(d, 13, 15, 105, 110, 100, 105),
        _bar(d, 13, 50, 111, 112, 110.8, 111.5),  # entry
        _bar(d, 14, 0, 112, 115, 112.0, 114),  # completes; trail -> 112
        _bar(d, 14, 20, 113, 114, 111.5, 112),  # hits trailed SL 112
        _bar(d, 15, 10, 112, 113, 111, 112),
    ]
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=10, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_EXECUTED
    assert res["exit_reason"] == EXIT_STOP
    assert res["stop_loss"] == 112.0
    assert res["exit_price"] == 112.0


def test_trailing_sl_bearish_previous_candle_high():
    d = date(2024, 1, 2)
    bars = [
        _bar(d, 13, 15, 105, 110, 100, 105),
        _bar(d, 13, 50, 99, 99.5, 98, 98.5),  # bearish entry below 100
        _bar(d, 14, 0, 98, 98.5, 96, 97),  # completes; trail -> 98.5
        _bar(d, 14, 20, 97.5, 99.2, 97, 98),  # hits trailed SL 98.5
        _bar(d, 15, 10, 98, 99, 97, 98),
    ]
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BEARISH, lot_size=10, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_EXECUTED
    assert res["exit_reason"] == EXIT_STOP
    assert res["stop_loss"] == 98.5
    assert res["exit_price"] == 98.5


def test_weekend_next_trading_day():
    from backend.services.lunchedge.calendar_util import next_trading_day

    # Friday -> Monday
    assert next_trading_day(date(2024, 1, 5)) == date(2024, 1, 8)


def test_missing_lot_size():
    d = date(2024, 1, 2)
    bars = _session_bars(d, breakout="bull")
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=None, cfg=CFG, bars=bars
    )
    assert res["status"] == STATUS_MISSING_LOT


def test_missing_price_data():
    d = date(2024, 1, 2)
    res = simulate_setup(
        trade_date=d, symbol="TEST", direction=DIR_BULLISH, lot_size=10, cfg=CFG, bars=[]
    )
    assert res["status"] == STATUS_MISSING_PRICE


def test_duplicate_pdf_records():
    text = "\n".join(
        [
            "Date Symbol Type",
            "02/01/2024 RELIANCE BULL",
            "02/01/2024 RELIANCE BULL",
            "02/01/2024 TCS BEAR",
        ]
    )
    report = parse_universe_text(text)
    assert report.valid_records == 2
    assert report.duplicate_records == 1
    assert report.bull_records == 1
    assert report.bear_records == 1


def test_pdf_date_abuts_symbol():
    text = "\n".join(
        [
            "15/09/2026SOLARINDS BULL",
            "01/10/2026KALYANKJILBULL",
            "07/09/2026 SYRMA BEAR",
        ]
    )
    report = parse_universe_text(text)
    assert report.valid_records == 3
    assert report.invalid_rows == []
    syms = {r["symbol"] for r in report.rows}
    assert syms == {"SOLARINDS", "KALYANKJIL", "SYRMA"}


def test_simultaneous_bull_and_bear_candidates():
    text = "\n".join(
        [
            "02/01/2024 AAA BULL",
            "02/01/2024 AAA BEAR",
        ]
    )
    report = parse_universe_text(text)
    assert report.valid_records == 2
    dirs = {r["trade_direction"] for r in report.rows}
    assert dirs == {"BULLISH", "BEARISH"}
