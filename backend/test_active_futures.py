"""Unit tests for Active Futures % change, filters, sort, sector stars, daily trend."""

from __future__ import annotations

from datetime import date, datetime, timedelta

import pytz

from backend.services.active_futures.compute import (
    TREND_DOWN,
    TREND_FLAT,
    TREND_UP,
    aligned_trend,
    attach_ema_fields,
    attach_gainers_losers,
    build_row,
    ema_last,
    build_tod_volume_averages,
    candle_color,
    compute_daily_trend,
    compute_slot_rvol,
    continuous_last_candle_run,
    floor_15m_ist,
    format_pct_change,
    is_gainer,
    is_loser,
    is_pivot_high,
    is_pivot_low,
    pct_change_from_open,
    resample_5m_to_15m,
    row_qualifies_glow,
    sector_averages,
    sector_stars,
    sort_by_weighted_score,
    sort_gainers,
    sort_losers,
    split_gainers_losers,
    trend_aligned_for_panel,
    weighted_sort_score,
)
from backend.services.active_futures.job import (
    _snapshot_usable,
    session_date_for,
    shows_today_session,
)
from backend.services.active_futures.streak import (
    completed_session_15m,
    enrich_rows_with_candle_runs,
    interleave_gainers_losers,
    session_15m_bars,
    _bucket_key,
    _metrics_from_bars,
)
from backend.services.lunchedge.calendar_util import previous_trading_day


def test_pct_change_from_today_open_not_prev_close():
    # prev close 1250, open 1240, LTP 1246 => +0.48%
    pct = pct_change_from_open(1246, 1240)
    assert pct is not None
    assert abs(pct - 0.4838709677) < 1e-6
    assert format_pct_change(pct) == "+0.48%"
    vs_prev = (1246 - 1250) / 1250 * 100
    assert abs(pct - vs_prev) > 0.1


def test_pct_change_negative_and_sign():
    pct = pct_change_from_open(1230, 1240)
    assert pct is not None
    assert pct < 0
    assert format_pct_change(pct).startswith("-")
    assert format_pct_change(1.2) == "+1.20%"


def test_skip_missing_or_zero_open():
    assert pct_change_from_open(1246, 0) is None
    assert pct_change_from_open(1246, None) is None
    assert pct_change_from_open(None, 1240) is None
    assert pct_change_from_open(0, 1240) is None
    assert build_row(symbol="X", sector="Nifty IT", ltp=100, today_open=0) is None


def test_gainer_loser_filters_strict():
    assert is_gainer(1.01) is True
    assert is_gainer(1.0) is False
    assert is_gainer(0.99) is False
    assert is_loser(-1.01) is True
    assert is_loser(-1.0) is False
    assert is_loser(-0.99) is False
    assert is_gainer(None) is False


def test_sort_gainers_highest_first_losers_most_negative_first():
    rows = [
        {"symbol": "A", "pct_change": 1.5},
        {"symbol": "B", "pct_change": 3.2},
        {"symbol": "C", "pct_change": 2.0},
        {"symbol": "D", "pct_change": -1.2},
        {"symbol": "E", "pct_change": -4.0},
        {"symbol": "F", "pct_change": -2.5},
        {"symbol": "G", "pct_change": 0.4},
    ]
    gainers, losers = split_gainers_losers(rows)
    assert [r["symbol"] for r in gainers] == ["B", "C", "A"]
    assert [r["symbol"] for r in losers] == ["E", "F", "D"]
    assert [r["symbol"] for r in sort_gainers(gainers)] == ["B", "C", "A"]
    assert [r["symbol"] for r in sort_losers(losers)] == ["E", "F", "D"]


def test_sector_average_uses_all_names_not_only_movers():
    rows = [
        {"symbol": "A", "sector": "IT", "pct_change": 2.0},
        {"symbol": "B", "sector": "IT", "pct_change": 0.2},
        {"symbol": "C", "sector": "BANK", "pct_change": -0.5},
        {"symbol": "D", "sector": "BANK", "pct_change": -2.5},
    ]
    avgs = sector_averages(rows)
    assert abs(avgs["IT"] - 1.1) < 1e-9
    assert abs(avgs["BANK"] - (-1.5)) < 1e-9


def test_sector_stars_top3_positive_bottom3_negative():
    avgs = {
        "S1": 2.5,
        "S2": 1.8,
        "S3": 0.4,
        "S4": 0.1,
        "Z": 0.0,
        "W1": -0.2,
        "W2": -1.1,
        "W3": -1.7,
        "W4": -3.0,
    }
    stars = sector_stars(avgs)
    assert stars["S1"] == "green"
    assert stars["S2"] == "green"
    assert stars["S3"] == "green"
    assert "S4" not in stars
    assert "Z" not in stars
    assert stars["W4"] == "red"
    assert stars["W3"] == "red"
    assert stars["W2"] == "red"
    assert "W1" not in stars


def test_sector_stars_require_signed_average():
    stars = sector_stars({"UP": 1.2, "FLAT": 0.0, "DN": -0.8})
    assert stars == {"UP": "green", "DN": "red"}


def test_attach_recomputes_stars_and_counts():
    rows = [
        build_row(symbol="AAA", sector="IT", ltp=110, today_open=100),
        build_row(symbol="BBB", sector="IT", ltp=101, today_open=100),
        build_row(symbol="CCC", sector="BANK", ltp=90, today_open=100),
        build_row(symbol="DDD", sector="BANK", ltp=99, today_open=100),
        build_row(symbol="EEE", sector="AUTO", ltp=100.5, today_open=100),
    ]
    packed = attach_gainers_losers([r for r in rows if r])
    assert packed["gainer_count"] == 1
    assert packed["loser_count"] == 1
    assert packed["gainers"][0]["symbol"] == "AAA"
    assert packed["losers"][0]["symbol"] == "CCC"
    stars = packed["sectors"]["stars"]
    assert stars.get("IT") == "green"
    assert stars.get("BANK") == "red"


def _flat_then(highs_lows):
    """Build candles from (high, low) pairs; close midway."""
    out = []
    start = date(2026, 1, 1)
    for i, (h, l) in enumerate(highs_lows):
        d = start + timedelta(days=i)
        out.append({"date": d.isoformat(), "high": h, "low": l, "close": (h + l) / 2, "open": l})
    return out


def test_pivot_high_low_strict_and_confirmed_after_three_bars():
    # Index 3 is a pivot high: 20 > neighbors 10,11,12 and 12,11,10
    highs = [10, 11, 12, 20, 12, 11, 10]
    assert is_pivot_high(highs, 3) is True
    # Not yet confirmable at last bar without 3 right bars — function requires right bars present
    assert is_pivot_high(highs, 5) is False
    lows = [20, 19, 18, 10, 18, 19, 20]
    assert is_pivot_low(lows, 3) is True
    # Equal neighbor is not a pivot
    highs_eq = [10, 11, 12, 20, 20, 11, 10]
    assert is_pivot_high(highs_eq, 3) is False


def _series_with_structure():
    """
    110 bars. Two pivot highs and two pivot lows with higher-low / lower-high
    so display rules can fire. Pad with a slow drift so min 100 candles is met.
    """
    bars = []
    # 70 quiet bars around 100
    for i in range(70):
        px = 100 + (i % 3) * 0.1
        bars.append((px + 0.4, px - 0.4))
    # Pivot low 1 around index 73 (need 3 left/right)
    pattern = [
        (101.0, 99.5),
        (101.2, 99.4),
        (101.1, 99.3),
        (100.8, 98.0),  # 73 pivot low candidate 98.0
        (101.0, 99.0),
        (101.3, 99.2),
        (101.4, 99.4),
        (103.5, 100.0),  # 77
        (104.0, 100.5),
        (105.8, 101.0),  # 79 pivot high candidate 105.8
        (104.2, 101.2),
        (103.8, 100.8),
        (103.5, 100.6),
        (103.0, 99.8),
        (102.6, 99.5),
        (102.4, 99.0),  # 85
        (102.8, 99.4),
        (103.0, 99.6),  # 87 pivot low?  keep descending then bounce
        (102.2, 98.6),  # 88
        (101.8, 98.2),  # 89 pivot low 98.2? wait we want HIGHER low than 98.0
    ]
    # Rebuild a cleaner explicit pattern after pad
    bars = []
    for i in range(80):
        px = 100.0
        bars.append((px + 0.5, px - 0.5))
    # After 80 bars of 100.5/99.5, inject swings with room for 3/3 pivots.
    swing = [
        (100.6, 99.6),
        (100.7, 99.7),
        (100.8, 99.8),
        (100.4, 97.0),  # pivot low A = 97.0
        (100.6, 99.4),
        (100.7, 99.5),
        (100.8, 99.6),
        (101.0, 99.7),
        (101.2, 99.8),
        (101.4, 99.9),
        (108.0, 100.2),  # pivot high A = 108
        (101.5, 100.1),
        (101.4, 100.0),
        (101.3, 99.9),
        (101.2, 99.8),
        (101.1, 99.7),
        (101.0, 99.6),
        (100.9, 98.2),  # pivot low B = 98.2 (higher than 97.0)
        (101.0, 99.5),
        (101.1, 99.6),
        (101.2, 99.7),
        (101.3, 99.8),
        (101.4, 99.9),
        (101.5, 100.0),
        (106.0, 100.1),  # pivot high B = 106 (lower than 108)
        (101.4, 100.0),
        (101.3, 99.9),
        (101.2, 99.8),
        (101.1, 99.7),
        (110.0, 100.5),  # break above last pivot high 106 → state UP
        (109.0, 100.4),
        (108.5, 100.3),
    ]
    bars.extend(swing)
    return _flat_then(bars)


def test_ema_last_seeds_with_sma_then_smooths():
    closes = [float(i) for i in range(1, 6)]
    assert ema_last(closes, 5) == 3.0
    assert ema_last(closes, 6) is None
    stepped = ema_last([10.0, 10.0, 10.0, 16.0], 3)
    # SMA seed 10, then 16 * 0.5 + 10 * 0.5
    assert stepped is not None and abs(stepped - 13.0) < 1e-9


def test_sideways_ema_recheck_only_when_pivot_trend_is_flat():
    up = {
        "trend": "flat",
        "ltp": 110,
        "ema20": 105,
        "ema50": 100,
    }
    down = {
        "trend": "flat",
        "ltp": 90,
        "ema20": 95,
        "ema50": 100,
    }
    mixed = {
        "trend": "flat",
        "ltp": 102,
        "ema20": 105,
        "ema50": 100,
    }
    already_down = {"trend": "down", "ltp": 110, "ema20": 105, "ema50": 100}
    assert aligned_trend(up) == TREND_UP
    assert aligned_trend(down) == TREND_DOWN
    assert aligned_trend(mixed) == TREND_FLAT
    assert aligned_trend(already_down) == TREND_DOWN
    assert trend_aligned_for_panel(up, "gain") is True
    assert trend_aligned_for_panel(down, "gain") is False
    assert trend_aligned_for_panel(mixed, "gain") is True
    assert trend_aligned_for_panel(down, "lose") is True
    assert trend_aligned_for_panel(up, "lose") is False
    assert trend_aligned_for_panel({"trend": "up"}, "lose") is False
    assert trend_aligned_for_panel({"trend": "down"}, "gain") is False


def test_attach_ema_fields_uses_completed_closes():
    candles = [{"close": float(100 + i)} for i in range(60)]
    details = attach_ema_fields({}, candles)
    assert details["ema_bars"] == 60
    assert details["ema_close"] == 159.0
    assert details["ema20"] is not None and details["ema50"] is not None
    assert details["ema20"] > details["ema50"]


def test_trend_insufficient_data_is_flat():
    candles = _flat_then([(100.5, 99.5)] * 20)
    out = compute_daily_trend(candles)
    assert out["insufficient"] is True
    assert out["trend"] == TREND_FLAT


def test_trend_up_requires_higher_pivot_low():
    candles = _series_with_structure()
    assert len(candles) >= 100
    out = compute_daily_trend(candles)
    assert out["insufficient"] is False
    assert out["state"] == "UP"
    assert out["last_pivot_low"] is not None and out["prev_pivot_low"] is not None
    assert out["last_pivot_low"] > out["prev_pivot_low"]
    assert out["trend"] == TREND_UP


def test_trend_down_requires_lower_pivot_high():
    bars = []
    for _ in range(80):
        bars.append((100.5, 99.5))
    swing = [
        (100.6, 99.6),
        (100.7, 99.7),
        (100.8, 99.8),
        (108.0, 100.2),  # pivot high A = 108
        (101.4, 100.0),
        (101.3, 99.9),
        (101.2, 99.8),
        (101.1, 99.7),
        (101.0, 99.6),
        (100.9, 99.5),
        (100.6, 94.0),  # pivot low A = 94
        (100.8, 99.2),
        (100.9, 99.3),
        (101.0, 99.4),
        (101.1, 99.5),
        (101.2, 99.6),
        (101.3, 99.7),
        (106.0, 100.0),  # pivot high B = 106 (lower)
        (101.2, 99.6),
        (101.1, 99.5),
        (101.0, 99.4),
        (100.9, 99.3),
        (100.8, 99.2),
        (100.7, 99.1),
        (100.5, 90.0),  # break below pivot low 94 → state DOWN
        (100.4, 90.5),
        (100.3, 91.0),
    ]
    bars.extend(swing)
    # pad already 80 + swing > 100
    candles = _flat_then(bars)
    assert len(candles) >= 100
    out = compute_daily_trend(candles)
    assert out["state"] == "DOWN"
    assert out["last_pivot_high"] is not None and out["prev_pivot_high"] is not None
    assert out["last_pivot_high"] < out["prev_pivot_high"]
    assert out["trend"] == TREND_DOWN


def test_trend_state_up_without_higher_low_is_flat_display():
    bars = []
    for _ in range(90):
        bars.append((100.5, 99.5))
    swing = [
        (100.6, 99.6),
        (100.7, 99.7),
        (100.8, 99.8),
        (100.4, 97.5),  # pivot low A
        (100.6, 99.4),
        (100.7, 99.5),
        (100.8, 99.6),
        (101.0, 99.7),
        (106.5, 100.0),  # pivot high
        (101.2, 99.8),
        (101.1, 99.7),
        (101.0, 99.6),
        (100.8, 97.0),  # pivot low B LOWER than A
        (100.9, 99.4),
        (101.0, 99.5),
        (101.1, 99.6),
        (108.0, 100.2),  # break high → UP but lower low → grey
        (107.0, 100.1),
        (106.5, 100.0),
        (106.2, 99.9),
    ]
    bars.extend(swing)
    out = compute_daily_trend(_flat_then(bars))
    assert out["state"] == "UP"
    if out["last_pivot_low"] is not None and out["prev_pivot_low"] is not None:
        if out["last_pivot_low"] <= out["prev_pivot_low"]:
            assert out["trend"] == TREND_FLAT


def _ohlc(o: float, c: float) -> dict:
    hi = max(o, c)
    lo = min(o, c)
    return {"open": o, "high": hi, "low": lo, "close": c}


def test_candle_color_green_red_doji():
    assert candle_color(100, 101) == "green"
    assert candle_color(100, 99) == "red"
    assert candle_color(100, 100) is None
    assert candle_color(None, 100) is None


def test_continuous_last_run_green_after_mixed():
    # 2 green, 3 red, 1 green → last continuous run is 1 green → 🔥1
    bars = [
        _ohlc(100, 101),
        _ohlc(101, 102),
        _ohlc(102, 101),
        _ohlc(101, 100),
        _ohlc(100, 99),
        _ohlc(99, 100),
    ]
    run = continuous_last_candle_run(bars)
    assert run["color"] == "green"
    assert run["count"] == 1
    assert run["label"] == "🔥1"


def test_continuous_last_run_red():
    # 4 green then 2 red → 🔴2
    bars = [
        _ohlc(100, 101),
        _ohlc(101, 102),
        _ohlc(102, 103),
        _ohlc(103, 104),
        _ohlc(104, 103),
        _ohlc(103, 102),
    ]
    run = continuous_last_candle_run(bars)
    assert run["color"] == "red"
    assert run["count"] == 2
    assert run["label"] == "🔴2"


def test_continuous_last_run_doji_breaks_streak():
    # 3 green, doji, 2 green → last run is 2 green (doji broke prior streak)
    bars = [
        _ohlc(100, 101),
        _ohlc(101, 102),
        _ohlc(102, 103),
        _ohlc(103, 103),  # doji
        _ohlc(103, 104),
        _ohlc(104, 105),
    ]
    run = continuous_last_candle_run(bars)
    assert run["color"] == "green"
    assert run["count"] == 2
    assert run["label"] == "🔥2"


def test_continuous_last_run_ends_on_doji_empty():
    bars = [_ohlc(100, 101), _ohlc(101, 102), _ohlc(102, 102)]
    run = continuous_last_candle_run(bars)
    assert run["color"] is None
    assert run["count"] == 0
    assert run["label"] is None


def test_continuous_last_run_empty():
    run = continuous_last_candle_run([])
    assert run == {"color": None, "count": 0, "label": None}


def test_completed_session_15m_drops_forming_bar():
    IST = pytz.timezone("Asia/Kolkata")
    session = date(2026, 3, 18)
    bars = []
    for h, m in [(9, 15), (9, 30), (9, 45), (10, 0), (10, 15)]:
        ts = IST.localize(datetime(2026, 3, 18, h, m, 0))
        bars.append(
            {
                "timestamp": ts,
                "open": 100.0,
                "high": 101.0,
                "low": 99.0,
                "close": 100.5,
                "volume": 1000.0,
            }
        )
    # At 10:17 the 10:15 bar is still forming → drop it
    now = IST.localize(datetime(2026, 3, 18, 10, 17, 0))
    done = completed_session_15m(bars, session=session, now=now)
    assert len(done) == 4
    assert done[-1]["timestamp"].hour == 10 and done[-1]["timestamp"].minute == 0


def test_rvol_uses_last_completed_15m_slot_not_forming():
    """RVOL numerator = last completed 15m bar; forming slot is excluded."""
    IST = pytz.timezone("Asia/Kolkata")
    session = date(2026, 12, 18)
    bars = []
    for h, m, vol in [
        (14, 15, 300.0),
        (14, 30, 610.0),  # last completed at 14:58 → RVOL numerator
        (14, 45, 222.25),  # forming — must NOT be used
    ]:
        ts = IST.localize(datetime(2026, 12, 18, h, m, 0))
        bars.append(
            {
                "timestamp": ts,
                "open": 100.0,
                "high": 101.0,
                "low": 99.0,
                "close": 100.5,
                "volume": vol,
            }
        )
    now = IST.localize(datetime(2026, 12, 18, 14, 58, 0))
    streak = completed_session_15m(bars, session=session, now=now)
    rvol_bars = session_15m_bars(bars, session=session, now=now, include_forming=False)
    assert streak is not None
    assert len(streak) == 2
    assert streak[-1]["timestamp"].minute == 30
    assert len(rvol_bars) == 2
    assert rvol_bars[-1]["timestamp"].minute == 30
    assert rvol_bars[-1]["volume"] == 610.0

    tod_pack = {
        "averages": {"14:30": 400.0, "14:45": 401.32},
        "counts": {"14:30": 10, "14:45": 10},
    }
    metrics = _metrics_from_bars(
        streak, rvol_bars, session=session, tod_pack=tod_pack, instrument_key="NSE_FO|RBL"
    )
    assert metrics["rvol_tod"] == "14:30"
    assert abs(metrics["rvol_slot_volume"] - 610.0) < 1e-9
    assert abs(metrics["rvol_avg_volume"] - 400.0) < 1e-9
    assert abs(metrics["rvol"] - (610.0 / 400.0) * 100.0) < 0.05
    # Forming-slot math must not be used (~55%)
    forming_wrong = compute_slot_rvol(222.25, 401.32)
    assert forming_wrong is not None and forming_wrong < 60


def test_rvol_cache_bucket_is_15m():
    """Metrics cache invalidates when a new 15m candle completes."""
    IST = pytz.timezone("Asia/Kolkata")
    a = _bucket_key(IST.localize(datetime(2026, 12, 18, 14, 51, 0)))
    b = _bucket_key(IST.localize(datetime(2026, 12, 18, 14, 58, 0)))
    c = _bucket_key(IST.localize(datetime(2026, 12, 18, 15, 0, 0)))
    assert a == b == "2026-12-18 14:45"
    assert c == "2026-12-18 15:00"
    assert a != c


def test_interleave_gainers_losers_fair_order():
    gainers = [{"symbol": f"G{i}", "instrument_key": f"kG{i}"} for i in range(5)]
    losers = [{"symbol": f"L{i}", "instrument_key": f"kL{i}"} for i in range(3)]
    mixed = interleave_gainers_losers(gainers, losers)
    assert [r["symbol"] for r in mixed] == [
        "G0",
        "L0",
        "G1",
        "L1",
        "G2",
        "L2",
        "G3",
        "G4",
    ]


def test_enrich_interleave_reaches_losers_under_fetch_cap(monkeypatch):
    """With gainers-first ordering, losers were blank; interleaved order fills both."""
    import backend.services.active_futures.streak as streak_mod

    streak_mod._mem.clear()
    streak_mod._tod_mem.clear()
    streak_mod._last_by_ik.clear()

    def fake_resolve(instrument_key, *, session, now=None, force=False, max_wait=2.5):
        return {
            "color": "green",
            "count": 2,
            "label": "2↑",
            "rvol": 150.0,
            "rvol_days": 10,
            "rvol_slot_volume": 100.0,
            "rvol_avg_volume": 66.0,
            "day_volume": 500.0,
            "rvol_tod": "14:30",
        }

    monkeypatch.setattr(streak_mod, "resolve_candle_run", fake_resolve)
    monkeypatch.setattr(streak_mod, "_SLEEP_SEC", 0.0)

    gainers = [
        {"symbol": f"G{i}", "instrument_key": f"NSE_FO|G{i}", "pct_change": 2.0 + i * 0.1}
        for i in range(8)
    ]
    losers = [
        {"symbol": f"L{i}", "instrument_key": f"NSE_FO|L{i}", "pct_change": -2.0 - i * 0.1}
        for i in range(8)
    ]
    movers = interleave_gainers_losers(gainers, losers)
    enrich_rows_with_candle_runs(
        movers,
        session=date(2026, 12, 18),
        now=_af_ist(2026, 12, 18, 14, 50),
        budget_sec=30.0,
        max_fetches=8,
    )
    # Cap=8 with interleave → 4 gainers + 4 losers enriched (not 8 gainers)
    g_ok = sum(1 for r in gainers if r.get("rvol") is not None)
    l_ok = sum(1 for r in losers if r.get("rvol") is not None)
    assert g_ok == 4
    assert l_ok == 4


def test_resample_5m_to_15m_session_aligned():
    IST = pytz.timezone("Asia/Kolkata")
    bars5 = []
    for m, o, c, v in [(15, 100, 101, 10), (20, 101, 102, 20), (25, 102, 103, 30)]:
        ts = IST.localize(datetime(2026, 3, 18, 9, m, 0))
        bars5.append(
            {"timestamp": ts, "open": o, "high": max(o, c), "low": min(o, c), "close": c, "volume": v}
        )
    ts = IST.localize(datetime(2026, 3, 18, 9, 30, 0))
    bars5.append(
        {"timestamp": ts, "open": 103, "high": 104, "low": 102, "close": 103.5, "volume": 40}
    )
    out = resample_5m_to_15m(bars5)
    assert len(out) == 2
    assert out[0]["timestamp"].hour == 9 and out[0]["timestamp"].minute == 15
    assert out[0]["open"] == 100
    assert out[0]["close"] == 103
    assert out[0]["volume"] == 60
    assert out[1]["timestamp"].minute == 30
    assert floor_15m_ist(IST.localize(datetime(2026, 3, 18, 9, 47, 0))).minute == 45


def test_rvol_slot_calc_and_min_days():
    assert compute_slot_rvol(200, 100) == 200.0
    assert compute_slot_rvol(50, 100) == 50.0
    assert compute_slot_rvol(10, 0) is None
    assert compute_slot_rvol(None, 100) is None

    IST = pytz.timezone("Asia/Kolkata")
    session = date(2026, 3, 18)
    candles = []
    for d in (date(2026, 3, 16), date(2026, 3, 17)):
        ts = IST.localize(datetime(d.year, d.month, d.day, 10, 15, 0))
        candles.append(
            {"timestamp": ts, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 100.0}
        )
    pack = build_tod_volume_averages(
        candles,
        session=session,
        lookback_days=10,
        min_days=3,
        prior_dates=[date(2026, 3, 16), date(2026, 3, 17)],
    )
    assert "10:15" not in pack["averages"]

    ts = IST.localize(datetime(2026, 3, 13, 10, 15, 0))
    candles.append(
        {"timestamp": ts, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 200.0}
    )
    pack2 = build_tod_volume_averages(
        candles,
        session=session,
        lookback_days=10,
        min_days=3,
        prior_dates=[date(2026, 3, 13), date(2026, 3, 16), date(2026, 3, 17)],
    )
    assert abs(pack2["averages"]["10:15"] - (100 + 100 + 200) / 3) < 1e-9
    assert pack2["counts"]["10:15"] == 3
    sess_bar = IST.localize(datetime(2026, 3, 18, 10, 15, 0))
    candles_with_today = candles + [
        {"timestamp": sess_bar, "open": 1, "high": 1, "low": 1, "close": 1, "volume": 9999.0}
    ]
    pack3 = build_tod_volume_averages(
        candles_with_today,
        session=session,
        lookback_days=10,
        min_days=3,
        prior_dates=[date(2026, 3, 13), date(2026, 3, 16), date(2026, 3, 17)],
    )
    assert abs(pack3["averages"]["10:15"] - pack2["averages"]["10:15"]) < 1e-9


def test_glow_requires_all_three_conditions():
    base = {
        "symbol": "AAA",
        "trend": "up",
        "sector_star": "green",
        "rvol": 150.0,
    }
    assert row_qualifies_glow(base, panel="gain") is True
    assert row_qualifies_glow({**base, "trend": "down"}, panel="gain") is False
    assert row_qualifies_glow({**base, "sector_star": "red"}, panel="gain") is False
    assert row_qualifies_glow({**base, "rvol": 120.0}, panel="gain") is False
    assert row_qualifies_glow({**base, "rvol": None}, panel="gain") is False

    lose = {"symbol": "BBB", "trend": "down", "sector_star": "red", "rvol": 200.0}
    assert row_qualifies_glow(lose, panel="lose") is True
    assert row_qualifies_glow({**lose, "trend": "up"}, panel="lose") is False
    assert row_qualifies_glow({**lose, "sector_star": "green"}, panel="lose") is False
    assert row_qualifies_glow({**lose, "rvol": 100.0}, panel="lose") is False


def test_weighted_sort_score_and_tiebreak():
    rows = [
        {
            "symbol": "B",
            "pct_change": 5.0,
            "sector_star": "green",
            "trend": "up",
            "rvol": 300,
            "candle_run_count": 6,
            "candle_run_color": "green",
        },
        {
            "symbol": "A",
            "pct_change": 4.0,
            "sector_star": None,
            "trend": "flat",
            "rvol": None,
            "candle_run_count": 0,
            "candle_run_color": None,
        },
        {
            "symbol": "C",
            "pct_change": 2.0,
            "sector_star": "green",
            "trend": "up",
            "rvol": 150,
            "candle_run_count": 3,
            "candle_run_color": "green",
        },
    ]
    sc_b = weighted_sort_score(rows[0], panel="gain")
    sc_a = weighted_sort_score(rows[1], panel="gain")
    assert sc_b["score"] > sc_a["score"]
    # Full max: 30+20+20+20+10 = 100 (needs |%chg| >= 5)
    assert abs(sc_b["score"] - 100.0) < 1e-6
    # Missing factors → 0; only pct: min(4,5)/5*30 = 24
    assert abs(sc_a["score"] - 24.0) < 1e-6
    ordered = sort_by_weighted_score(rows, panel="gain")
    assert [r["symbol"] for r in ordered] == ["B", "C", "A"]
    tie = [
        {"symbol": "Z", "pct_change": 3.0, "rvol": None, "trend": "flat", "sector_star": None},
        {"symbol": "Y", "pct_change": 3.0, "rvol": None, "trend": "flat", "sector_star": None},
        {"symbol": "X", "pct_change": 2.5, "rvol": None, "trend": "flat", "sector_star": None},
    ]
    ordered_tie = sort_by_weighted_score(tie, panel="gain")
    assert [r["symbol"] for r in ordered_tie] == ["Y", "Z", "X"]


def _af_ist(y: int, m: int, d: int, hh: int, mm: int) -> datetime:
    return pytz.timezone("Asia/Kolkata").localize(datetime(y, m, d, hh, mm, 0))


def test_session_date_weekday_before_0855_is_prev_day():
    # Wednesday 18 Mar 2026 08:54 → previous trading day Tue 17 Mar
    now = _af_ist(2026, 3, 18, 8, 54)
    assert shows_today_session(now) is False
    assert session_date_for(now) == date(2026, 3, 17)
    # 08:55–08:59 still previous day (no prepare window)
    assert session_date_for(_af_ist(2026, 3, 18, 8, 55)) == date(2026, 3, 17)
    assert session_date_for(_af_ist(2026, 3, 18, 8, 59)) == date(2026, 3, 17)


def test_session_date_weekday_at_or_after_0900_is_today():
    now = _af_ist(2026, 3, 18, 9, 0)
    assert shows_today_session(now) is True
    assert session_date_for(now) == date(2026, 3, 18)
    assert session_date_for(_af_ist(2026, 3, 18, 15, 30)) == date(2026, 3, 18)


def test_session_date_weekend_is_last_trading_day():
    # Saturday 21 Mar 2026 → Friday 20 Mar
    sat = _af_ist(2026, 3, 21, 12, 0)
    assert session_date_for(sat) == date(2026, 3, 20)
    assert session_date_for(sat) == previous_trading_day(date(2026, 3, 21))
    # Sunday morning also last trading day
    assert session_date_for(_af_ist(2026, 3, 22, 8, 0)) == date(2026, 3, 20)


def test_session_date_holiday_is_last_trading_day():
    # Republic Day 2026-01-26 (Mon) in NSE_KNOWN_HOLIDAYS → Fri 23 Jan
    hol = _af_ist(2026, 1, 26, 10, 0)
    assert session_date_for(hol) == date(2026, 1, 23)
    assert session_date_for(hol) == previous_trading_day(date(2026, 1, 26))


def test_snapshot_usable_requires_rows_or_movers():
    assert _snapshot_usable(None) is False
    assert _snapshot_usable({}) is False
    assert _snapshot_usable({"ok": True, "gainer_count": 0, "loser_count": 0}) is False
    assert _snapshot_usable({"quoted_count": 10, "rows": []}) is True
    assert _snapshot_usable({"gainers": [{"symbol": "X"}], "losers": []}) is True
    assert _snapshot_usable({"rows": [{"symbol": "X", "pct_change": 0.1}]}) is True


def test_session_date_friday_0200_is_thursday():
    # Fri 18 Dec 2026 02:00 IST → Thu 17 Dec (before 09:00 cutover)
    now = _af_ist(2026, 12, 18, 2, 0)
    assert shows_today_session(now) is False
    assert session_date_for(now) == date(2026, 12, 17)


def test_enrich_respects_budget_and_never_raises(monkeypatch):
    """Under slow candle fetches, enrich stops within budget and still applies rows."""
    import backend.services.active_futures.streak as streak_mod

    streak_mod._mem.clear()
    streak_mod._tod_mem.clear()
    streak_mod._last_by_ik.clear()
    calls = []

    def slow_fetch(instrument_key, *, days_back=2, max_wait=2.5):
        calls.append(instrument_key)
        import time as _time

        _time.sleep(0.12)
        return []

    monkeypatch.setattr(streak_mod, "_fetch_15m", slow_fetch)
    monkeypatch.setattr(streak_mod, "_SLEEP_SEC", 0.0)

    rows = [
        {"symbol": f"S{i}", "instrument_key": f"NSE_FO|K{i}", "pct_change": 2.0}
        for i in range(20)
    ]
    session = date(2026, 12, 18)
    now = _af_ist(2026, 12, 18, 10, 0)
    fetched = enrich_rows_with_candle_runs(
        rows, session=session, now=now, budget_sec=0.35, max_fetches=50
    )
    assert fetched < 20
    assert len(calls) >= fetched  # long fetch may call once per resolve
    for r in rows:
        assert "candle_run_count" in r
        assert r.get("candle_run_label") is None or isinstance(r["candle_run_label"], str)
        assert "rvol" in r  # present even when missing (None)


def test_enrich_max_fetches_cap(monkeypatch):
    import backend.services.active_futures.streak as streak_mod

    streak_mod._mem.clear()
    streak_mod._tod_mem.clear()
    streak_mod._last_by_ik.clear()

    def instant_fetch(instrument_key, *, days_back=2, max_wait=2.5):
        return []

    monkeypatch.setattr(streak_mod, "_fetch_15m", instant_fetch)
    monkeypatch.setattr(streak_mod, "_SLEEP_SEC", 0.0)

    rows = [
        {"symbol": f"S{i}", "instrument_key": f"NSE_FO|K{i}", "pct_change": -2.0}
        for i in range(15)
    ]
    fetched = enrich_rows_with_candle_runs(
        rows,
        session=date(2026, 12, 18),
        now=_af_ist(2026, 12, 18, 11, 0),
        budget_sec=30.0,
        max_fetches=5,
    )
    assert fetched == 5


def test_refresh_saves_before_enrich(monkeypatch):
    """Snapshot must be persisted even when candle enrich hangs / fails."""
    import backend.services.active_futures.job as job_mod

    saves = []
    universe = [
        {
            "symbol": "AAA",
            "sector": "IT",
            "future_key": "NSE_FO|AAA",
            "future_symbol": "AAA-FUT",
        }
    ]

    monkeypatch.setattr(job_mod, "load_stock_futures_universe", lambda: universe)
    monkeypatch.setattr(
        job_mod,
        "fetch_futures_quotes",
        lambda keys: {"NSE_FO|AAA": {"ltp": 110.0, "open": 100.0}},
    )
    monkeypatch.setattr(
        job_mod,
        "ensure_trends",
        lambda *a, **k: {"AAA": {"trend": "flat", "state": "FLAT"}},
    )
    monkeypatch.setattr(job_mod, "include_today_candle", lambda *a, **k: True)
    monkeypatch.setattr(job_mod.dbp, "ensure_tables", lambda: None)
    monkeypatch.setattr(job_mod.dbp, "load_snapshot", lambda: None)

    def capture_save(payload, session_date=None, stale=False, last_error=None):
        saves.append(dict(payload))

    monkeypatch.setattr(job_mod.dbp, "save_snapshot", capture_save)
    monkeypatch.setattr(job_mod, "_refresh_sector_heatmap", lambda *a, **k: False)

    enrich_calls = []

    def blocking_enrich(rows, *, session, now=None, **kwargs):
        enrich_calls.append(len(saves))
        raise RuntimeError("simulated Upstox RL hang / failure")

    # refresh_snapshot imports from this module at call time
    import backend.services.active_futures.streak as streak_mod

    monkeypatch.setattr(streak_mod, "enrich_rows_with_candle_runs", blocking_enrich)

    now = _af_ist(2026, 12, 18, 10, 5)
    out = job_mod.refresh_snapshot(reason="test-save-first", now=now, force=True)
    assert out.get("ok") is True
    assert out.get("quoted_count") == 1
    assert len(saves) >= 1
    assert saves[0]["streak_fetches"] == 0
    assert saves[0]["gainer_count"] == 1
    # Enrich ran after first save
    assert enrich_calls == [1]


# --- Sector heatmap ---------------------------------------------------------

from backend.services.active_futures import sectors as sector_hm  # noqa: E402


def test_sector_entries_dedupe_alias_and_exclude_index_futures():
    pairs = [
        ("SBIN", "NSE_INDEX|Nifty PSU Bank"),
        ("PNB", "NSE_INDEX|Nifty PSU Bank"),
        ("BAJFINANCE", "NSE_INDEX|Nifty Financial Services"),
        ("HDFCLIFE", "NSE_INDEX|Nifty Fin Service"),
        ("NIFTY", "NSE_INDEX|Nifty 50"),
        ("BANKNIFTY", "NSE_INDEX|Nifty Bank"),
        ("ODD", "Banking"),
        ("NOSECTOR", None),
    ]
    entries = sector_hm.sector_index_entries(pairs)
    keys = [e["key"] for e in entries]
    assert keys.count("NSE_INDEX|Nifty PSU Bank") == 1
    assert "NSE_INDEX|Nifty Fin Service" in keys
    assert "NSE_INDEX|Nifty Financial Services" not in keys
    assert "NSE_INDEX|Nifty 50" not in keys
    assert "NSE_INDEX|Nifty Bank" not in keys
    assert len(entries) == 2
    names = {e["key"]: e["name"] for e in entries}
    assert names["NSE_INDEX|Nifty PSU Bank"] == "PSU Bank"
    assert names["NSE_INDEX|Nifty Fin Service"] == "Financial Services"
    assert sector_hm.clean_sector_name("NSE_INDEX|Nifty Something New") == "Something New"


def _hm_entries(*names):
    return [{"key": f"NSE_INDEX|Nifty {n}", "name": n, "index_name": f"Nifty {n}"} for n in names]


def test_sector_items_pct_vs_open_sorted_desc_missing_last():
    entries = _hm_entries("A", "B", "C", "D")
    quotes = {
        "NSE_INDEX|Nifty A": {"open": 100.0, "ltp": 99.0},  # -1%
        "NSE_INDEX|Nifty B": {"open": 200.0, "ltp": 204.0},  # +2%
        "NSE_INDEX|Nifty C": {"open": 0.0, "ltp": 50.0},  # bad open → missing
    }
    items = sector_hm.build_sector_items(entries, quotes)
    assert [i["name"] for i in items] == ["B", "A", "C", "D"]
    assert abs(items[0]["pct_change"] - 2.0) < 1e-9
    assert abs(items[1]["pct_change"] + 1.0) < 1e-9
    assert items[2]["pct_change"] is None and items[3]["pct_change"] is None


def test_sector_items_carry_previous_same_session_value():
    entries = _hm_entries("A", "B")
    prev = [{"key": "NSE_INDEX|Nifty A", "pct_change": 0.5, "open": 1, "ltp": 1.005}]
    items = sector_hm.build_sector_items(
        entries, {"NSE_INDEX|Nifty B": {"open": 10.0, "ltp": 10.1}}, previous=prev
    )
    by = {i["name"]: i for i in items}
    assert by["A"]["pct_change"] == 0.5 and by["A"]["source"] == "carried"
    assert [i["name"] for i in items] == ["B", "A"]


def test_sector_heatmap_bucket_aligns_to_nse_15m():
    assert sector_hm.heatmap_bucket(_af_ist(2026, 12, 18, 9, 5), prior_only=False) == "pre-open"
    assert sector_hm.heatmap_bucket(_af_ist(2026, 12, 18, 9, 15), prior_only=False) == "09:15"
    assert sector_hm.heatmap_bucket(_af_ist(2026, 12, 18, 9, 29), prior_only=False) == "09:15"
    assert sector_hm.heatmap_bucket(_af_ist(2026, 12, 18, 9, 30), prior_only=False) == "09:30"
    assert sector_hm.heatmap_bucket(_af_ist(2026, 12, 18, 15, 35), prior_only=False) == "15:30"
    assert sector_hm.heatmap_bucket(_af_ist(2026, 12, 20, 14, 0), prior_only=True) == "session"


def test_sector_heatmap_due_rules():
    now = _af_ist(2026, 12, 18, 10, 20)
    full = {
        "session_date": "2026-12-18",
        "bucket": "10:15",
        "attempted_epoch": now.timestamp() - 60,
        "items": [{"pct_change": 1.0}],
    }
    due = sector_hm.sector_heatmap_due
    assert due(None, session_iso="2026-12-18", bucket="10:15", now=now)
    assert not due(full, session_iso="2026-12-18", bucket="10:15", now=now)
    assert due(full, session_iso="2026-12-18", bucket="10:30", now=now)
    assert due(full, session_iso="2026-12-19", bucket="10:15", now=now)
    assert due(full, session_iso="2026-12-18", bucket="10:15", now=now, force=True)
    partial = dict(full, items=[{"pct_change": 1.0}, {"pct_change": None}])
    assert not due(partial, session_iso="2026-12-18", bucket="10:15", now=now)
    stale_try = dict(partial, attempted_epoch=now.timestamp() - sector_hm.RETRY_SEC - 1)
    assert due(stale_try, session_iso="2026-12-18", bucket="10:15", now=now)


def test_refresh_sector_heatmap_prior_session_and_cache():
    calls = []

    def fake_fetch(keys, *, session, prior_only):
        calls.append((tuple(keys), session, prior_only))
        return {"NSE_INDEX|Nifty A": {"open": 100.0, "ltp": 101.0, "source": "daily_candle"}}

    payload = {"session_date": "2026-12-18"}
    now = _af_ist(2026, 12, 20, 14, 0)  # Sunday → Fri 18 Dec values
    changed = sector_hm.refresh_sector_heatmap(
        payload,
        session=date(2026, 12, 18),
        now=now,
        prior_only=True,
        entries=_hm_entries("A", "B"),
        fetch=fake_fetch,
    )
    assert changed
    hm = payload["sector_heatmap"]
    assert hm["session_date"] == "2026-12-18" and hm["prior_session"] is True
    assert hm["available_count"] == 1 and hm["complete"] is False
    assert hm["items"][0]["name"] == "A" and hm["items"][1]["pct_change"] is None
    assert calls[0][2] is True
    # Within retry window → no second fetch
    again = sector_hm.refresh_sector_heatmap(
        payload,
        session=date(2026, 12, 18),
        now=now,
        prior_only=True,
        entries=_hm_entries("A", "B"),
        fetch=fake_fetch,
    )
    assert again is False and len(calls) == 1


def test_refresh_sector_heatmap_fetch_failure_shows_missing_not_raise():
    def boom(keys, *, session, prior_only):
        raise RuntimeError("401 token expired")

    payload = {}
    assert sector_hm.refresh_sector_heatmap(
        payload,
        session=date(2026, 12, 18),
        now=_af_ist(2026, 12, 18, 11, 0),
        prior_only=False,
        entries=_hm_entries("A"),
        fetch=boom,
    )
    assert payload["sector_heatmap"]["items"][0]["pct_change"] is None


def test_refresh_publishes_before_sector_heatmap_and_saves_it(monkeypatch):
    """Sector heatmap runs after the gainers/losers publish and is persisted even if enrich fails."""
    import backend.services.active_futures.job as job_mod
    import backend.services.active_futures.streak as streak_mod

    saves = []
    universe = [{"symbol": "AAA", "sector": "IT", "future_key": "NSE_FO|AAA", "future_symbol": "AAA-FUT"}]
    monkeypatch.setattr(job_mod, "load_stock_futures_universe", lambda: universe)
    monkeypatch.setattr(
        job_mod, "fetch_futures_quotes", lambda keys: {"NSE_FO|AAA": {"ltp": 110.0, "open": 100.0}}
    )
    monkeypatch.setattr(job_mod, "ensure_trends", lambda *a, **k: {"AAA": {"trend": "flat"}})
    monkeypatch.setattr(job_mod, "include_today_candle", lambda *a, **k: True)
    monkeypatch.setattr(job_mod.dbp, "ensure_tables", lambda: None)
    monkeypatch.setattr(job_mod.dbp, "load_snapshot", lambda: None)
    monkeypatch.setattr(job_mod, "_mem_snapshot", None)
    monkeypatch.setattr(
        job_mod.dbp,
        "save_snapshot",
        lambda payload, session_date=None, stale=False, last_error=None: saves.append(dict(payload)),
    )
    sector_calls = []

    def fake_sector(payload, *, session, now, prior_only, force=False):
        sector_calls.append(len(saves))
        payload["sector_heatmap"] = {"session_date": session.isoformat(), "items": []}
        return True

    monkeypatch.setattr(job_mod.sector_hm, "refresh_sector_heatmap", fake_sector)

    def failing_enrich(rows, *, session, now=None, **kwargs):
        raise RuntimeError("enrich failed")

    monkeypatch.setattr(streak_mod, "enrich_rows_with_candle_runs", failing_enrich)
    out = job_mod.refresh_snapshot(reason="test", now=_af_ist(2026, 12, 18, 10, 5), force=True)
    assert out["ok"] is True
    assert sector_calls == [1]  # after the first publish
    assert "sector_heatmap" not in saves[0]
    assert "sector_heatmap" in saves[-1]

    # Sector failure must not block the publish either.
    saves.clear()

    def raising_sector(*a, **k):
        raise RuntimeError("sector down")

    monkeypatch.setattr(job_mod.sector_hm, "refresh_sector_heatmap", raising_sector)
    monkeypatch.setattr(job_mod, "_mem_snapshot", None)
    out = job_mod.refresh_snapshot(reason="test", now=_af_ist(2026, 12, 18, 10, 20), force=True)
    assert out["ok"] is True and len(saves) == 1


def test_symbol_sector_keys_match_heatmap_card_keys():
    """Every row's sector_key is exactly one heatmap card key (aliases canonicalised)."""
    pairs = [
        ("SBIN", "NSE_INDEX|Nifty PSU Bank"),
        ("bajfinance", "NSE_INDEX|Nifty Financial Services"),
        ("HDFCLIFE", "NSE_INDEX|Nifty Fin Service"),
        ("ODD", "Banking"),
        ("NOSECTOR", None),
    ]
    keys = sector_hm.symbol_sector_keys(pairs)
    cards = {e["key"] for e in sector_hm.sector_index_entries(pairs)}
    assert keys == {
        "SBIN": "NSE_INDEX|Nifty PSU Bank",
        "BAJFINANCE": "NSE_INDEX|Nifty Fin Service",
        "HDFCLIFE": "NSE_INDEX|Nifty Fin Service",
    }
    assert set(keys.values()) <= cards

    rows = [{"symbol": "SBIN", "pct_change": 2.0}, {"symbol": "ODD", "pct_change": -3.0}]
    tagged = sector_hm.tag_rows_with_sector_keys(rows, keys)
    assert [r["sector_key"] for r in tagged] == ["NSE_INDEX|Nifty PSU Bank", None]
    assert "sector_key" not in rows[0]  # cached snapshot rows are not mutated


def test_public_payload_tags_rows_gainers_losers_with_sector_key(monkeypatch):
    import backend.services.active_futures.job as job_mod

    monkeypatch.setattr(
        job_mod.sector_hm, "load_symbol_sector_keys", lambda **k: {"SBIN": "NSE_INDEX|Nifty PSU Bank"}
    )
    row = {"symbol": "SBIN", "pct_change": 2.0}
    out = job_mod._public_payload(
        {"session_date": "2026-12-18", "rows": [row], "gainers": [row], "losers": []},
        now=_af_ist(2026, 12, 18, 10, 5),
    )
    assert out["rows"][0]["sector_key"] == "NSE_INDEX|Nifty PSU Bank"
    assert out["gainers"][0]["sector_key"] == "NSE_INDEX|Nifty PSU Bank"
    assert out["losers"] == []
