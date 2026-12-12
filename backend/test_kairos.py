"""Unit tests for TWCTO Kairos pre-open CSV processing, 1m momentum engine, and WS priority."""

from datetime import date, datetime
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest

from backend.services.kairos.csv_processor import KairosCsvError, parse_preopen_csv
from backend.services.kairos.engine import evaluate_1m_momentum
from backend.services.kairos.config import (
    BIAS_BEARISH,
    BIAS_BULLISH,
    BIAS_NONE,
    STAGE_ARMED,
    STAGE_INVALID,
    STAGE_READY_BUY,
    STAGE_READY_SELL,
    STAGE_WATCHING,
)
from backend.services.kairos.service import get_trade_log_payload
from backend.services import upstox_market_feed as umf

IST = ZoneInfo("Asia/Kolkata")


def test_parse_preopen_csv_filters_and_computes_qty_ratio():
    csv_text = "\n".join(
        [
            'SYMBOL,"PREV. CLOSE","BEST BID QTY","BEST ASK QTY","%CHANGE"',
            'RELIANCE,"1,350.50","25,000","500","2.15"',         # BULLISH: ratio = 50.0 (>20), bid > 1000
            'TCS,"3,800.00","15,000","0","1.40"',                # BULLISH: ask=0 -> infinite ratio
            'INFY,"1,500.00","900","10","1.20"',                 # NONE: bid <= 1000
            'HDFCBANK,"1,700.00","20,000","1,000","0.90"',       # NONE: ratio == 20.0 (must be > 20)
            'SBIN,"820.00","200","10,000","-1.85"',              # BEARISH: ratio = 50.0 (>20), ask > 1000
            'ICICIBANK,"1,250.00","0","5,000","-0.75"',          # BEARISH: bid=0 -> infinite ratio
            'AXISBANK,"1,100.00","100","800","-2.00"',           # NONE: ask <= 1000
            'ITC,"450.00","5,000","5,000","0.00"',               # NONE: %CHANGE == 0
        ]
    ).encode("utf-8")
    rows = parse_preopen_csv(csv_text)
    by_sym = {r["symbol"]: r for r in rows}

    assert by_sym["RELIANCE"]["bias"] == BIAS_BULLISH
    assert by_sym["RELIANCE"]["qty_ratio"] == pytest.approx(50.0)
    assert by_sym["RELIANCE"]["qty_ratio_infinite"] is False
    assert by_sym["RELIANCE"]["prev_close"] == pytest.approx(1350.5)

    assert by_sym["TCS"]["bias"] == BIAS_BULLISH
    assert by_sym["TCS"]["qty_ratio_infinite"] is True

    assert by_sym["INFY"]["bias"] == BIAS_NONE
    assert by_sym["HDFCBANK"]["bias"] == BIAS_NONE

    assert by_sym["SBIN"]["bias"] == BIAS_BEARISH
    assert by_sym["SBIN"]["qty_ratio"] == pytest.approx(50.0)
    assert by_sym["SBIN"]["qty_ratio_infinite"] is False

    assert by_sym["ICICIBANK"]["bias"] == BIAS_BEARISH
    assert by_sym["ICICIBANK"]["qty_ratio_infinite"] is True

    assert by_sym["AXISBANK"]["bias"] == BIAS_NONE
    assert by_sym["ITC"]["bias"] == BIAS_NONE


def test_parse_preopen_csv_missing_required_column_raises():
    with pytest.raises(KairosCsvError, match="Missing required CSV column"):
        parse_preopen_csv(b"SYMBOL,PREV. CLOSE,BEST BID QTY\nRELIANCE,100,2000\n")


def test_trade_log_payload_groups_by_date_with_direction():
    rows = [
        {"trade_date": "2026-04-15", "symbol": "RELIANCE", "bias": BIAS_BULLISH, "qty_ratio": 50.0},
        {"trade_date": "2026-04-15", "symbol": "SBIN", "bias": BIAS_BEARISH, "qty_ratio": 40.0},
        {"trade_date": "2026-04-14", "symbol": "TCS", "bias": BIAS_BULLISH, "qty_ratio": 30.0},
    ]
    with patch("backend.services.kairos.service.list_qualified_trade_log", return_value=rows), patch(
        "backend.services.kairos.service.ensure_tables"
    ):
        payload = get_trade_log_payload()

    assert payload["ok"] is True
    assert payload["total"] == 3
    assert [s["date"] for s in payload["sections"]] == ["2026-04-15", "2026-04-14"]
    assert payload["sections"][0]["rows"][0]["direction"] == "Bullish"
    assert payload["sections"][0]["rows"][1]["direction"] == "Bearish"
    assert len(payload["sections"][0]["rows"]) == 2
    assert len(payload["sections"][1]["rows"]) == 1


def _candle(hh: int, mm: int, o: float, h: float, l: float, c: float, d: date = date(2026, 4, 15)):
    ts = datetime(d.year, d.month, d.day, hh, mm, 0, tzinfo=IST)
    return {"timestamp": ts.isoformat(), "open": o, "high": h, "low": l, "close": c}


def test_evaluate_1m_momentum_bullish_armed_and_ready_buy():
    d = date(2026, 4, 15)
    # 09:15 bar still open at 09:15:30 -> WATCHING
    c1 = _candle(9, 15, 100.0, 105.0, 99.5, 104.0, d)
    res0 = evaluate_1m_momentum(
        BIAS_BULLISH,
        [c1],
        session_date=d,
        now_ist=datetime(2026, 4, 15, 9, 15, 30, tzinfo=IST),
    )
    assert res0["signal_stage"] == STAGE_WATCHING

    # 09:15 bar closed green at 09:16:05 -> ARMED
    res1 = evaluate_1m_momentum(
        BIAS_BULLISH,
        [c1],
        session_date=d,
        now_ist=datetime(2026, 4, 15, 9, 16, 5, tzinfo=IST),
    )
    assert res1["signal_stage"] == STAGE_ARMED
    assert res1["first_1m_high"] == pytest.approx(105.0)
    assert res1["ready_time_hhmm"] is None

    # 09:16 bar closes at 104.8 (not > 105.0) -> still ARMED
    c2 = _candle(9, 16, 104.0, 105.5, 103.5, 104.8, d)
    res2 = evaluate_1m_momentum(
        BIAS_BULLISH,
        [c1, c2],
        session_date=d,
        now_ist=datetime(2026, 4, 15, 9, 17, 5, tzinfo=IST),
    )
    assert res2["signal_stage"] == STAGE_ARMED

    # 09:17 bar closes at 105.4 (> 105.0) -> READY_BUY at 09:18 (bar close time)
    c3 = _candle(9, 17, 104.8, 106.0, 104.5, 105.4, d)
    res3 = evaluate_1m_momentum(
        BIAS_BULLISH,
        [c1, c2, c3],
        session_date=d,
        now_ist=datetime(2026, 4, 15, 9, 18, 5, tzinfo=IST),
    )
    assert res3["signal_stage"] == STAGE_READY_BUY
    assert res3["ready_time_hhmm"] == "09:18"

    # Subsequent bar drops back -> READY_BUY and ready_time_hhmm remain sticky
    c4 = _candle(9, 18, 105.4, 105.5, 102.0, 102.5, d)
    res4 = evaluate_1m_momentum(
        BIAS_BULLISH,
        [c1, c2, c3, c4],
        session_date=d,
        now_ist=datetime(2026, 4, 15, 9, 19, 5, tzinfo=IST),
        existing_state={"signal_stage": STAGE_READY_BUY, "ready_time_hhmm": "09:18"},
    )
    assert res4["signal_stage"] == STAGE_READY_BUY
    assert res4["ready_time_hhmm"] == "09:18"


def test_evaluate_1m_momentum_invalid_first_candle_marks_invalid():
    d = date(2026, 4, 15)
    # Bullish with red 1st 1m candle -> INVALID
    c1 = _candle(9, 15, 105.0, 106.0, 100.0, 101.0, d)  # red
    c2 = _candle(9, 16, 101.0, 108.0, 101.0, 107.0, d)  # closes above 106, but 1st bar was red
    res = evaluate_1m_momentum(
        BIAS_BULLISH,
        [c1, c2],
        session_date=d,
        now_ist=datetime(2026, 4, 15, 9, 17, 5, tzinfo=IST),
    )
    assert res["signal_stage"] == STAGE_INVALID
    assert res["ready_time_hhmm"] is None

    # Bearish with green 1st 1m candle -> INVALID
    b1 = _candle(9, 15, 100.0, 106.0, 99.0, 104.0, d)  # green
    b2 = _candle(9, 16, 104.0, 104.5, 95.0, 96.0, d)
    res_bear = evaluate_1m_momentum(
        BIAS_BEARISH,
        [b1, b2],
        session_date=d,
        now_ist=datetime(2026, 4, 15, 9, 17, 5, tzinfo=IST),
    )
    assert res_bear["signal_stage"] == STAGE_INVALID
    assert res_bear["ready_time_hhmm"] is None


def test_evaluate_1m_momentum_bearish_armed_and_ready_sell():
    d = date(2026, 4, 15)
    c1 = _candle(9, 15, 200.0, 201.0, 195.0, 196.0, d)  # red
    c2 = _candle(9, 16, 196.0, 196.5, 194.0, 194.2, d)  # close < 195.0 -> READY_SELL at 09:17
    res = evaluate_1m_momentum(
        BIAS_BEARISH,
        [c1, c2],
        session_date=d,
        now_ist=datetime(2026, 4, 15, 9, 17, 5, tzinfo=IST),
    )
    assert res["signal_stage"] == STAGE_READY_SELL
    assert res["first_1m_low"] == pytest.approx(195.0)
    assert res["ready_time_hhmm"] == "09:17"


def test_kairos_ws_priority_places_keys_first_and_locks():
    orig_providers = dict(umf._PROVIDER_KEYS)
    orig_lock_provider = umf._PRIORITY_LOCK_PROVIDER
    orig_lock_until = umf._PRIORITY_LOCK_UNTIL_MONO
    try:
        umf._PROVIDER_KEYS.clear()
        umf._PROVIDER_KEYS["momentx"] = {"NSE_INDEX|Nifty 50", "NSE_EQ|INE002A01018"}
        umf._PROVIDER_KEYS["kairos"] = {"NSE_EQ|INE999K01011", "NSE_EQ|INE888K01012"}

        combined = sorted(set().union(*umf._PROVIDER_KEYS.values()))
        ordered = umf._prioritize_subscribe_keys(combined)
        assert set(ordered[:2]) == {"NSE_EQ|INE888K01012", "NSE_EQ|INE999K01011"}
        assert "NSE_INDEX|Nifty 50" in ordered[2:]

        # Priority lock blocks non-priority callers while WS thread is alive
        class _AliveThread:
            def is_alive(self):
                return True

        orig_thread = umf._FEED_THREAD
        try:
            umf._FEED_THREAD = _AliveThread()
            umf._PRIORITY_LOCK_PROVIDER = "kairos"
            umf._PRIORITY_LOCK_UNTIL_MONO = 1e18
            assert umf.is_priority_ws_locked(caller_provider="momentx") is True
            assert umf.is_priority_ws_locked(caller_provider="kairos") is False

            # Release lock clears it
            umf._PRIORITY_LOCK_PROVIDER = None
            umf._PRIORITY_LOCK_UNTIL_MONO = 0.0
            assert umf.is_priority_ws_locked(caller_provider="momentx") is False
        finally:
            umf._FEED_THREAD = orig_thread
    finally:
        umf._PROVIDER_KEYS.clear()
        umf._PROVIDER_KEYS.update(orig_providers)
        umf._PRIORITY_LOCK_PROVIDER = orig_lock_provider
        umf._PRIORITY_LOCK_UNTIL_MONO = orig_lock_until
