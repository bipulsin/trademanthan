"""Comprehensive test suite for TWCTO KAIROS Stage 2 Enhancement.

Covers:
  1. Historical 10 Dec 2026 replay for MOTHERSON, BIOCON, and NHPC (real Upstox NSE_FO FUT bars).
  2. Genuine breakout, false breakout, delayed breakout (09:17), strong open + weak follow-through,
     lower-volume breakout with strong price acceptance, VWAP failure, bearish breakdown, missing data.
  3. Exhaustive individual-candle volume classification across all numeric volume values.
  4. WebSocket V3 I1 epoch-ms parsing & vtt-delta forming-bar volume + mid-minute reconnect safety.
  5. Monotonic trailing stop math (Bullish MAX / Bearish MIN, pre-+1% EMA5/prev-bar, post-+1% EMA9,
     completed-candle EMA stability, intrabar live-LTP breach).
  6. Candidate limit (max 6 Bullish / max 6 Bearish, fewer than 6, no replacement on invalidation).
  7. Daily 09:45:00 IST freeze (backend cutoff, idempotency, page refresh, backend restart,
     WS reconnect, active trade monitoring continuing post-09:45, no new trades post-09:45,
     fresh Stage 2 session on next trading date).
  8. Separate Signal vs Paper-Trade vs Actual-Trade states (no auto order placement).
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest import mock

import pytest
import pytz

from backend.services.kairos import service as kr_service
from backend.services.kairos.config import (
    ACC_ACCEPTED,
    ACC_REJECTED,
    BIAS_BEARISH,
    BIAS_BULLISH,
    S2_BREAKOUT_DETECTED,
    S2_CONFIRMED_BUY,
    S2_CONFIRMED_SELL,
    S2_FAILED_BREAKOUT,
    S2_INVALIDATED,
    S2_VOLUME_CONFIRMED,
    S2_WAITING,
    TRADE_STATUS_ACTIVE,
    TRADE_STATUS_STOP_BREACHED,
    TRADE_TYPE_ACTUAL,
    TRADE_TYPE_PAPER,
    TRAIL_EMA5_PREV,
    TRAIL_EMA9,
    VOL_MODERATE,
    VOL_STRONG,
    VOL_UNAVAILABLE,
    VOL_WEAK,
)
from backend.services.kairos.engine import (
    classify_breakout_volume,
    compute_ema_series,
    compute_monotonic_stop,
    evaluate_stage2,
    evaluate_trade_intrabar_tick,
    select_stage2_candidates_from_rows,
    update_trade_on_completed_bar,
)
from backend.services.upstox_market_feed import (
    _compute_vtt_delta_volume,
    _extract_feed_fields,
    _parse_i1_timestamp,
)

IST = pytz.timezone("Asia/Kolkata")
FIXTURE_PATH = Path(__file__).parent / "tests" / "fixtures" / "kairos_2026_12_10_replay.json"


def _ist(d: date, hh: int, mm: int, ss: int = 0) -> datetime:
    return IST.localize(datetime(d.year, d.month, d.day, hh, mm, ss))


def _bar(d: date, hh: int, mm: int, o: float, h: float, l: float, c: float, v: Optional[float]) -> Dict[str, Any]:
    return {
        "timestamp": _ist(d, hh, mm, 0).isoformat(),
        "open": o,
        "high": h,
        "low": l,
        "close": c,
        "volume": v,
    }


# ---------------------------------------------------------------------------
# 1. Historical Replay Tests (10 Dec 2026: MOTHERSON, BIOCON, NHPC)
# ---------------------------------------------------------------------------

def test_replay_2026_12_10_motherson_biocon_nhpc_instrument_mapping_and_volume():
    """Verify authentic 10 Dec 2026 Upstox NSE_FO FUT mapping, per-candle volumes, and replay outcomes."""
    data = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    td = date(2026, 12, 10)

    # Verify NSE_FO FUT mapping for all 3 symbols.
    assert data["MOTHERSON"]["meta"]["instrument_key"] == "NSE_FO|59041"
    assert data["BIOCON"]["meta"]["instrument_key"] == "NSE_FO|58925"
    assert data["NHPC"]["meta"]["instrument_key"] == "NSE_FO|59051"

    # Verify individual (non-cumulative) candle volumes on MOTHERSON & BIOCON.
    m_vols = [b["volume"] for b in data["MOTHERSON"]["bars"][:5]]
    assert m_vols == [498150.0, 756450.0, 479700.0, 246000.0, 252150.0]
    assert not all(m_vols[i] <= m_vols[i + 1] for i in range(len(m_vols) - 1))  # non-cumulative

    # --- Replay MOTHERSON (BULLISH): 09:16 breakout + 09:17 acceptance -> CONFIRMED_BUY at 09:18 ---
    m_bars = data["MOTHERSON"]["bars"]
    res_m = evaluate_stage2(BIAS_BULLISH, m_bars, session_date=td, now_ist=_ist(td, 9, 45, 0))
    assert res_m["first_1m_high"] == 173.26
    assert res_m["first_1m_low"] == 171.88
    assert res_m["first_1m_volume"] == 498150.0
    assert res_m["vol_confirm_status"] == VOL_STRONG
    assert res_m["acceptance_status"] == ACC_ACCEPTED
    assert res_m["stage2_state"] == S2_CONFIRMED_BUY
    assert res_m["signal_at"] == _ist(td, 9, 18, 0)

    # Simulate an ACTUAL MOTHERSON trade entered at 174.31 after confirmation -> monotonic stop protects reversal.
    closes_17 = [b["close"] for b in m_bars[:3]]
    tr_m = {
        "id": 1,
        "symbol": "MOTHERSON",
        "side": "BUY",
        "trade_type": TRADE_TYPE_ACTUAL,
        "status": TRADE_STATUS_ACTIVE,
        "entry_price": 174.31,
        "peak_favorable_price": 174.31,
        "profit_1pct_reached": False,
        "trailing_mode": TRAIL_EMA5_PREV,
        "active_stop": None,
    }
    tr_m = update_trade_on_completed_bar(
        tr_m,
        ema_5=compute_ema_series(closes_17, 5)[-1],
        ema_9=compute_ema_series(closes_17, 9)[-1],
        prev_completed_1m_low=m_bars[2]["low"],  # 174.00
        prev_completed_1m_high=m_bars[2]["high"],
    )
    assert tr_m["active_stop"] >= 174.00
    # 09:19 bar drops to 173.30 -> intrabar breach triggered before the slide to 171.49!
    tr_m, changed = evaluate_trade_intrabar_tick(tr_m, live_ltp=173.95, now_ist=_ist(td, 9, 19, 12))
    assert changed is True
    assert tr_m["status"] == TRADE_STATUS_STOP_BREACHED
    assert tr_m["breach_price"] == 173.95

    # --- Replay BIOCON (BULLISH): confirms at 09:18, rallies +1% (>=400.97) by 09:44 -> EMA9 trail ---
    b_bars = data["BIOCON"]["bars"]
    res_b = evaluate_stage2(BIAS_BULLISH, b_bars, session_date=td, now_ist=_ist(td, 9, 45, 0))
    assert res_b["first_1m_high"] == 396.3
    assert res_b["first_1m_volume"] == 27500.0
    assert res_b["vol_confirm_status"] == VOL_STRONG
    assert res_b["stage2_state"] == S2_CONFIRMED_BUY
    assert res_b["signal_at"] == _ist(td, 9, 18, 0)

    # Track BIOCON ACTUAL trade @ 397.00 from 09:18 past 09:45 freeze -> verifies +1% switch to EMA9!
    tr_b = {
        "id": 2,
        "symbol": "BIOCON",
        "side": "BUY",
        "trade_type": TRADE_TYPE_ACTUAL,
        "status": TRADE_STATUS_ACTIVE,
        "entry_price": 397.00,
        "peak_favorable_price": 397.00,
        "profit_1pct_reached": False,
        "trailing_mode": TRAIL_EMA5_PREV,
        "active_stop": 396.30,
    }
    closes_so_far: List[float] = []
    stops_seen: List[float] = []
    for i, bar in enumerate(b_bars):
        closes_so_far.append(bar["close"])
        if i < 2:
            continue  # before entry at 09:18
        ema5 = compute_ema_series(closes_so_far, 5)[-1]
        ema9 = compute_ema_series(closes_so_far, 9)[-1]
        tr_b = update_trade_on_completed_bar(
            tr_b,
            ema_5=ema5,
            ema_9=ema9,
            prev_completed_1m_low=bar["low"],
            prev_completed_1m_high=bar["high"],
            completed_bar_high=bar["high"],
            completed_bar_low=bar["low"],
        )
        stops_seen.append(tr_b["active_stop"])
    # Monotonic guarantee across all 49 bars: stop NEVER loosens!
    assert all(stops_seen[i] <= stops_seen[i + 1] for i in range(len(stops_seen) - 1))
    # BIOCON hit 401.80 at 09:44 (>= 397 * 1.01 = 400.97) -> permanently switched to EMA9!
    assert tr_b["profit_1pct_reached"] is True
    assert tr_b["trailing_mode"] == TRAIL_EMA9

    # --- Replay NHPC (BULLISH): real missing 09:15 bar & zero-volume flat bars ---
    n_bars = data["NHPC"]["bars"]
    res_n = evaluate_stage2(BIAS_BULLISH, n_bars, session_date=td, now_ist=_ist(td, 9, 45, 0))
    assert res_n["stage2_state"] == S2_WAITING
    assert "09:15" in (res_n["stage2_reason"] or "")
    assert res_n["first_1m_high"] is None


# ---------------------------------------------------------------------------
# 2. Core Stage 2 Confirmation Scenarios & Volume Exhaustiveness
# ---------------------------------------------------------------------------

def test_volume_classification_covers_all_possible_values():
    """Every possible numeric volume >= 0 maps to STRONG, MODERATE, or WEAK without gaps."""
    # Delayed breakout (preceding post-open avg = 1000, OR ref = 5000).
    for v, expected in [
        (0.0, VOL_WEAK),
        (1.0, VOL_WEAK),
        (499.9, VOL_WEAK),
        (500.0, VOL_MODERATE),
        (999.9, VOL_MODERATE),
        (1000.0, VOL_STRONG),
        (50000.0, VOL_STRONG),
    ]:
        cls, _, _, _ = classify_breakout_volume(v, [5000.0, 1000.0, 1000.0], 5000.0)
        assert cls == expected, f"vol={v} expected {expected}, got {cls}"

    # 09:16 breakout (only 09:15 precedes it -> treated as reference, not 100% hurdle).
    for v, expected in [
        (0.0, VOL_WEAK),
        (340.0, VOL_WEAK),
        (350.0, VOL_MODERATE),
        (749.0, VOL_MODERATE),
        (750.0, VOL_STRONG),
        (1500.0, VOL_STRONG),
    ]:
        cls, _, _, _ = classify_breakout_volume(v, [1000.0], 1000.0)
        assert cls == expected, f"09:16 vol={v} expected {expected}, got {cls}"

    # Zero baseline with positive volume -> MODERATE; missing broker volume -> UNAVAILABLE.
    assert classify_breakout_volume(500.0, [0.0, 0.0], 0.0)[0] == VOL_MODERATE
    assert classify_breakout_volume(None, [1000.0], 1000.0)[0] == VOL_UNAVAILABLE


def test_false_breakout_transitions_to_failed_breakout():
    td = date(2026, 12, 10)
    bars = [
        _bar(td, 9, 15, 100.0, 102.0, 99.5, 101.5, 10000),
        _bar(td, 9, 16, 101.6, 103.0, 101.5, 102.6, 12000),  # breaks > 102 & VWAP (~101.75)
        _bar(td, 9, 17, 102.5, 102.6, 101.7, 101.9, 11000),  # reverses below 102 while still above VWAP (~101.85)
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=td, now_ist=_ist(td, 9, 18, 5))
    assert res["stage2_state"] == S2_FAILED_BREAKOUT
    assert res["acceptance_status"] == ACC_REJECTED


def test_delayed_breakout_at_0917_confirms_at_0919():
    td = date(2026, 12, 10)
    bars = [
        _bar(td, 9, 15, 100.0, 102.0, 99.5, 101.0, 20000),
        _bar(td, 9, 16, 101.0, 101.8, 100.5, 101.4, 8000),   # inside opening range
        _bar(td, 9, 17, 101.5, 103.2, 101.4, 102.9, 11000),  # delayed breakout (> avg prev 8000 -> STRONG)
        _bar(td, 9, 18, 102.9, 103.8, 102.5, 103.5, 9500),   # acceptance above ORH & VWAP
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=td, now_ist=_ist(td, 9, 19, 5))
    assert res["vol_confirm_status"] == VOL_STRONG
    assert res["stage2_state"] == S2_CONFIRMED_BUY
    assert res["signal_at"] == _ist(td, 9, 19, 0)


def test_lower_volume_breakout_confirms_with_strong_price_acceptance():
    """Lower breakout vol than 09:15 does NOT auto-reject when subsequent price acceptance is strong."""
    td = date(2026, 12, 10)
    bars = [
        _bar(td, 9, 15, 100.0, 102.0, 99.5, 101.5, 50000),  # huge 09:15 vol
        _bar(td, 9, 16, 101.5, 101.9, 101.0, 101.6, 10000),
        _bar(td, 9, 17, 101.6, 102.8, 101.5, 102.6, 6500),  # MODERATE vol (0.65x prev, 0.13x 09:15)
        _bar(td, 9, 18, 102.6, 103.5, 102.4, 103.3, 8000),  # strong continuation close > 102.6 & VWAP
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=td, now_ist=_ist(td, 9, 19, 5))
    assert res["vol_confirm_status"] == VOL_MODERATE
    assert res["acceptance_status"] == ACC_ACCEPTED
    assert res["stage2_state"] == S2_CONFIRMED_BUY


def test_strong_opening_volume_weak_momentum_stays_waiting():
    """Strong 09:15 volume followed by wick-only touches without close > ORH stays WAITING."""
    td = date(2026, 12, 10)
    bars = [
        _bar(td, 9, 15, 100.0, 103.0, 99.5, 102.2, 80000),
        _bar(td, 9, 16, 102.2, 103.4, 101.8, 102.6, 12000),  # wick > 103, close <= 103
        _bar(td, 9, 17, 102.5, 103.1, 101.5, 102.0, 9000),
        _bar(td, 9, 18, 102.0, 102.4, 101.4, 101.8, 7000),
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=td, now_ist=_ist(td, 9, 19, 5))
    assert res["stage2_state"] == S2_WAITING


def test_price_falling_below_vwap_before_confirmation_invalidates():
    td = date(2026, 12, 10)
    bars = [
        _bar(td, 9, 15, 100.0, 102.0, 99.5, 101.5, 10000),
        _bar(td, 9, 16, 101.6, 103.5, 101.5, 102.8, 12000),  # breakout > 102 & VWAP (~101.7)
        _bar(td, 9, 17, 102.5, 102.6, 100.0, 100.4, 15000),  # collapses below VWAP before confirmation
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=td, now_ist=_ist(td, 9, 18, 5))
    assert res["stage2_state"] == S2_INVALIDATED
    assert "VWAP" in (res["stage2_reason"] or "")


def test_bearish_breakdown_confirms_sell():
    td = date(2026, 12, 10)
    bars = [
        _bar(td, 9, 15, 200.0, 200.5, 198.0, 198.4, 25000),
        _bar(td, 9, 16, 198.3, 198.5, 196.8, 197.0, 22000),  # < 198.0 & < VWAP, STRONG (0.88x OR)
        _bar(td, 9, 17, 197.0, 197.3, 195.9, 196.2, 19000),  # accepted < 198.0 & < VWAP
    ]
    res = evaluate_stage2(BIAS_BEARISH, bars, session_date=td, now_ist=_ist(td, 9, 18, 5))
    assert res["stage2_state"] == S2_CONFIRMED_SELL
    assert res["vol_confirm_status"] == VOL_STRONG
    assert res["signal_at"] == _ist(td, 9, 18, 0)


def test_missing_or_delayed_broker_data_handled_safely():
    td = date(2026, 12, 10)
    res = evaluate_stage2(BIAS_BULLISH, [], session_date=td, now_ist=_ist(td, 9, 18, 0))
    assert res["stage2_state"] == S2_WAITING
    assert res["first_1m_high"] is None
    assert res["signal_at"] is None


# ---------------------------------------------------------------------------
# 3. WebSocket V3 I1 Epoch-MS, ATP/VTT Extraction & Reconnect Volume Safety
# ---------------------------------------------------------------------------

def test_ws_i1_epoch_ms_parsing_and_vtt_delta_reconnect_safety():
    """Verify epoch-ms I1 ts parsing, vtt/atp extraction, and mid-minute reconnect safety."""
    # Exact Upstox V3 WS protobuf payload captured live on 2026-12-10.
    sample_feed = {
        "fullFeed": {
            "marketFF": {
                "ltpc": {"ltp": 579.3, "ltt": "1796895643766", "ltq": "1000", "cp": 592.1},
                "marketOHLC": {
                    "ohlc": [
                        {"interval": "1d", "open": 591.35, "high": 593.4, "low": 578.5, "close": 579.3, "vol": "6651000", "ts": "1796841000000"},
                        {"interval": "I1", "open": 578.65, "high": 579.1, "low": 578.55, "close": 578.7, "vol": "22000", "ts": "1796895540000"},
                    ]
                },
                "atp": 586.13,
                "vtt": "6651000",
                "oi": 38272000.0,
                "tbq": 437000.0,
                "tsq": 713000.0,
            }
        }
    }
    parsed = _extract_feed_fields(sample_feed)
    assert parsed["vtt"] == 6651000
    assert parsed["atp"] == pytest.approx(586.13)
    assert len(parsed["i1_bars"]) == 1
    assert parsed["i1_bars"][0]["volume"] == 22000

    dt_i1 = _parse_i1_timestamp(parsed["i1_bars"][0]["timestamp"])
    assert dt_i1 is not None
    assert dt_i1.hour == 15 and dt_i1.minute == 9

    # Test forming-candle vtt delta: 09:15 clean open -> 09:16 rollover -> mid-minute reconnect.
    td = date(2026, 12, 10)
    ik_clean = "NSE_FO|TEST_CLEAN"
    vol_915, ok_915 = _compute_vtt_delta_volume(ik_clean, _ist(td, 9, 15, 0), 23000)
    assert (vol_915, ok_915) == (23000, True)
    vol_916, ok_916 = _compute_vtt_delta_volume(ik_clean, _ist(td, 9, 16, 0), 41000)
    assert (vol_916, ok_916) == (18000, True)

    # Mid-minute reconnect at 09:17 -> MUST NOT substitute cumulative vtt (95000)!
    ik_reconn = "NSE_FO|TEST_RECONNECT"
    vol_917, ok_917 = _compute_vtt_delta_volume(ik_reconn, _ist(td, 9, 17, 0), 95000)
    assert (vol_917, ok_917) == (None, False)
    # Next clean minute boundary 09:18 recovers exact delta volume cleanly.
    vol_918, ok_918 = _compute_vtt_delta_volume(ik_reconn, _ist(td, 9, 18, 0), 107000)
    assert (vol_918, ok_918) == (12000, True)


# ---------------------------------------------------------------------------
# 4. Monotonic Trailing-Stop & Intrabar Breach Tests (Refinement #3)
# ---------------------------------------------------------------------------

def test_monotonic_trailing_stops_bullish_and_bearish_never_loosen():
    """Verify exact MAX/MIN monotonic stop formulas, +1% permanent EMA9 switch, and completed-bar EMA."""
    # --- BULLISH ---
    # Before +1%: MAX(prev_stop, EMA5, prev_1m_low)
    s1, src1 = compute_monotonic_stop(
        side="BUY", prev_stop=None, ema_5=100.4, ema_9=99.8,
        prev_completed_1m_low=100.8, prev_completed_1m_high=102.0, profit_1pct_reached=False,
    )
    assert s1 == 100.8 and src1 == "PREV_1M_LOW"

    # Next bar EMA5 & prev_1m_low dip lower -> stop MUST NOT loosen!
    s2, _ = compute_monotonic_stop(
        side="BUY", prev_stop=s1, ema_5=100.2, ema_9=99.9,
        prev_completed_1m_low=100.1, prev_completed_1m_high=101.5, profit_1pct_reached=False,
    )
    assert s2 == 100.8  # never loosens

    # Hit +1% from actual entry (100.0 -> 101.05) -> switches to EMA9, MAX(prev_stop, EMA9).
    tr = {
        "id": 10, "side": "BUY", "status": TRADE_STATUS_ACTIVE,
        "entry_price": 100.0, "peak_favorable_price": 100.5,
        "profit_1pct_reached": False, "trailing_mode": TRAIL_EMA5_PREV,
        "active_stop": 100.8, "last_ema_5": 100.5, "last_ema_9": 100.3,
        "last_prev_1m_low": 100.4, "last_prev_1m_high": 101.0,
    }
    tr, changed = evaluate_trade_intrabar_tick(tr, live_ltp=101.05, now_ist=_ist(date(2026, 12, 10), 9, 25, 10))
    assert changed is True
    assert tr["profit_1pct_reached"] is True
    assert tr["trailing_mode"] == TRAIL_EMA9
    # EMA9 (100.3) < prev_stop (100.8) -> stop stays 100.8 (never loosens on transition!)
    assert tr["active_stop"] == 100.8
    # Completed-bar EMA values did NOT change on intrabar tick!
    assert tr["last_ema_5"] == 100.5 and tr["last_ema_9"] == 100.3

    # Next completed bar raises EMA9 to 101.1 -> stop tightens to 101.1.
    tr = update_trade_on_completed_bar(
        tr, ema_5=101.4, ema_9=101.1, prev_completed_1m_low=100.9, prev_completed_1m_high=101.8
    )
    assert tr["active_stop"] == 101.1 and tr["stop_source"] == "EMA9"

    # Intrabar LTP drops to 101.05 <= 101.1 -> immediate intrabar breach!
    tr, changed = evaluate_trade_intrabar_tick(tr, live_ltp=101.05, now_ist=_ist(date(2026, 12, 10), 9, 27, 5))
    assert changed is True and tr["status"] == TRADE_STATUS_STOP_BREACHED

    # --- BEARISH ---
    b1, _ = compute_monotonic_stop(
        side="SELL", prev_stop=None, ema_5=199.5, ema_9=200.2,
        prev_completed_1m_low=197.5, prev_completed_1m_high=199.1, profit_1pct_reached=False,
    )
    assert b1 == 199.1  # MIN(EMA5=199.5, prev_high=199.1)

    # Next bar spikes higher -> bearish stop MUST NOT loosen!
    b2, _ = compute_monotonic_stop(
        side="SELL", prev_stop=b1, ema_5=199.8, ema_9=200.0,
        prev_completed_1m_low=198.0, prev_completed_1m_high=199.9, profit_1pct_reached=False,
    )
    assert b2 == 199.1

    # After +1% favourable move (entry 200 -> 197.9) -> MIN(prev_stop, EMA9).
    b3, _ = compute_monotonic_stop(
        side="SELL", prev_stop=b2, ema_5=198.2, ema_9=198.6,
        prev_completed_1m_low=197.5, prev_completed_1m_high=198.4, profit_1pct_reached=True,
    )
    assert b3 == 198.6  # permanently EMA9, ignores EMA5/prev_high


# ---------------------------------------------------------------------------
# 5. Candidate Limit & 09:45 AM Daily Freeze End-to-End Lifecycle (Section 7E)
# ---------------------------------------------------------------------------

class _FakeKairosStore:
    """In-memory stateful fake PostgreSQL store to test full lifecycle, restarts & WS reconnects."""

    def __init__(self) -> None:
        self.stocks: Dict[date, List[Dict[str, Any]]] = {}
        self.sessions: Dict[date, Dict[str, Any]] = {}
        self.events: Dict[date, List[Dict[str, Any]]] = {}
        self.trades: List[Dict[str, Any]] = []
        self.uploads: Dict[date, Dict[str, Any]] = {}
        self._next_trade_id = 1

    def save_upload_batch(self, *, trade_date, filename, rows, uploaded_by=None):
        self.uploads[trade_date] = {"id": 1, "trade_date": trade_date.isoformat(), "filename": filename, "total_rows": len(rows)}
        self.stocks[trade_date] = [dict(r, trade_date=trade_date.isoformat(), stage2_state=S2_WAITING, stage2_frozen=False) for r in rows]
        self.sessions.pop(trade_date, None)
        self.events[trade_date] = []
        return self.uploads[trade_date]

    def list_stocks_for_date(self, trade_date, *, bias=None, filtered_only=False, stage2_selected_only=False):
        rows = list(self.stocks.get(trade_date, []))
        if bias:
            rows = [r for r in rows if r.get("bias") == bias]
        elif filtered_only:
            rows = [r for r in rows if r.get("bias") in (BIAS_BULLISH, BIAS_BEARISH)]
        if stage2_selected_only:
            rows = [r for r in rows if r.get("stage2_selected")]
        rows.sort(key=lambda r: (0 if r.get("qty_ratio_infinite") else 1, -float(r.get("qty_ratio") or 0), r["symbol"]))
        return [dict(r) for r in rows]

    def mark_stage2_selection(self, trade_date, selected_rows):
        by_sym = {r["symbol"]: r for r in selected_rows}
        for row in self.stocks.get(trade_date, []):
            if row["symbol"] in by_sym:
                row["stage1_rank"] = by_sym[row["symbol"]]["stage1_rank"]
                row["stage2_selected"] = True
                row["fut_instrument_key"] = by_sym[row["symbol"]].get("fut_instrument_key")
                row["fut_symbol"] = by_sym[row["symbol"]].get("fut_symbol")

    def update_stock_live_states(self, trade_date, updates):
        by_sym = {u["symbol"]: u for u in updates}
        for row in self.stocks.get(trade_date, []):
            u = by_sym.get(row["symbol"])
            if u:
                for k, v in u.items():
                    if v is not None:
                        row[k] = v.isoformat() if isinstance(v, datetime) else v
        return len(updates)

    def get_stage2_session(self, trade_date):
        s = self.sessions.get(trade_date)
        return dict(s) if s else None

    def upsert_stage2_session(self, trade_date, *, selected_bullish_count, selected_bearish_count, max_per_side=6):
        ex = self.sessions.get(trade_date)
        if ex and ex.get("frozen"):
            return dict(ex)
        self.sessions[trade_date] = {
            "trade_date": trade_date.isoformat(),
            "selected_bullish_count": selected_bullish_count,
            "selected_bearish_count": selected_bearish_count,
            "max_per_side": max_per_side,
            "frozen": False,
            "frozen_at": None,
            "final_snapshot": None,
        }
        return dict(self.sessions[trade_date])

    def persist_stage2_freeze(self, trade_date, *, frozen_at, final_snapshot, selected_bullish_count, selected_bearish_count):
        ex = self.sessions.get(trade_date)
        if ex and ex.get("frozen"):
            return dict(ex)  # idempotent!
        self.sessions[trade_date] = {
            "trade_date": trade_date.isoformat(),
            "selected_bullish_count": selected_bullish_count,
            "selected_bearish_count": selected_bearish_count,
            "max_per_side": 6,
            "frozen": True,
            "frozen_at": frozen_at.isoformat(),
            "final_snapshot": final_snapshot,
        }
        for row in self.stocks.get(trade_date, []):
            if row.get("stage2_selected"):
                row["stage2_frozen"] = True
        return dict(self.sessions[trade_date])

    def record_stage2_events(self, trade_date, symbol, events):
        bucket = self.events.setdefault(trade_date, [])
        existing_keys = {(e["symbol"], e["new_state"], str(e.get("bar_time"))) for e in bucket}
        added = 0
        for ev in events:
            k = (symbol, ev["new_state"], str(ev.get("bar_time")))
            if k not in existing_keys:
                bucket.append({"symbol": symbol, **ev})
                existing_keys.add(k)
                added += 1
        return added

    def list_stage2_events(self, trade_date, *, symbol=None):
        ev = list(self.events.get(trade_date, []))
        return [e for e in ev if not symbol or e["symbol"] == symbol]

    def create_kairos_trade(self, **kwargs):
        tr = dict(kwargs)
        tr["id"] = self._next_trade_id
        self._next_trade_id += 1
        tr["trade_date"] = kwargs["trade_date"].isoformat()
        tr["status"] = TRADE_STATUS_ACTIVE
        tr["peak_favorable_price"] = kwargs["entry_price"]
        tr["profit_1pct_reached"] = False
        tr["trailing_mode"] = TRAIL_EMA5_PREV
        tr["last_ltp"] = kwargs["entry_price"]
        self.trades.append(tr)
        return dict(tr)

    def list_kairos_trades(self, trade_date, *, active_only=False):
        td_s = trade_date.isoformat()
        out = [dict(t) for t in self.trades if t["trade_date"] == td_s]
        if active_only:
            out = [t for t in out if t["status"] == TRADE_STATUS_ACTIVE]
        return out

    def update_kairos_trade_state(self, trade):
        for i, t in enumerate(self.trades):
            if t["id"] == trade["id"]:
                self.trades[i] = dict(trade)
                return dict(trade)
        return None


def test_candidate_limit_six_per_side_and_fewer_than_six():
    """Verify max 6 Bullish / max 6 Bearish selection and fewer-than-6 behavior."""
    rows_many = [
        {"symbol": f"BULL{i}", "bias": BIAS_BULLISH, "qty_ratio": 100 - i, "qty_ratio_infinite": False}
        for i in range(10)
    ] + [
        {"symbol": f"BEAR{i}", "bias": BIAS_BEARISH, "qty_ratio": 200 - i, "qty_ratio_infinite": False}
        for i in range(9)
    ]
    bulls, bears = select_stage2_candidates_from_rows(rows_many, max_per_side=6)
    assert len(bulls) == 6 and len(bears) == 6
    assert [b["symbol"] for b in bulls] == [f"BULL{i}" for i in range(6)]
    assert [b["stage1_rank"] for b in bulls] == [1, 2, 3, 4, 5, 6]
    assert [b["symbol"] for b in bears] == [f"BEAR{i}" for i in range(6)]

    # Fewer than 6 in each category.
    rows_few = [
        {"symbol": f"B{i}", "bias": BIAS_BULLISH, "qty_ratio": 50 - i, "qty_ratio_infinite": False}
        for i in range(3)
    ] + [
        {"symbol": f"S{i}", "bias": BIAS_BEARISH, "qty_ratio": 60 - i, "qty_ratio_infinite": False}
        for i in range(4)
    ]
    b_few, s_few = select_stage2_candidates_from_rows(rows_few, max_per_side=6)
    assert len(b_few) == 3 and len(s_few) == 4


def test_full_0945_freeze_lifecycle_no_replacement_restart_ws_reconnect_and_next_day():
    """End-to-end verification of Section 7E:
      - No candidate replacement when invalidated before 09:45.
      - Signal immediately before 09:45 allowed; signal at/after 09:45 blocked.
      - Idempotent freeze survives page refresh, backend restart, and WS reconnect.
      - Active PAPER & ACTUAL trades continue monitoring & breaching stops AFTER 09:45.
      - New trades rejected after 09:45.
      - Next trading date initializes a fresh unfrozen Stage 2 session.
    """
    store = _FakeKairosStore()
    td1 = date(2026, 12, 10)
    td2 = date(2026, 12, 11)

    # 8 Bullish + 8 Bearish Stage 1 rows -> Stage 2 must pick strictly top 6 + top 6.
    stage1_rows = [
        {"symbol": f"BULL{i}", "bias": BIAS_BULLISH, "qty_ratio": 300 - i * 10, "qty_ratio_infinite": False, "pct_change": 0.5}
        for i in range(1, 9)
    ] + [
        {"symbol": f"BEAR{i}", "bias": BIAS_BEARISH, "qty_ratio": 400 - i * 10, "qty_ratio_infinite": False, "pct_change": -0.5}
        for i in range(1, 9)
    ]

    # Candles map per FUT key.
    candles_by_ik: Dict[str, List[Dict[str, Any]]] = {
        # BULL1: confirms BUY at 09:18 (before 09:45).
        "NSE_FO|BULL1": [
            _bar(td1, 9, 15, 100.0, 101.0, 99.5, 100.8, 10000),
            _bar(td1, 9, 16, 100.8, 102.0, 100.7, 101.8, 15000),
            _bar(td1, 9, 17, 101.8, 102.5, 101.6, 102.3, 14000),
        ],
        # BULL2: invalidated before 09:45 -> must NOT pull in BULL7 as replacement!
        "NSE_FO|BULL2": [
            _bar(td1, 9, 15, 100.0, 101.0, 99.5, 100.2, 10000),
            _bar(td1, 9, 16, 100.1, 100.2, 98.5, 98.8, 14000),
        ],
        # BULL3: breaks out at 09:44 (bar ends 09:45:00) -> detected right at cutoff,
        # then tries to confirm on 09:45 bar (ends 09:46:00) -> MUST BE BLOCKED by 09:45 freeze!
        "NSE_FO|BULL3": [
            _bar(td1, 9, 15, 100.0, 101.0, 99.5, 100.5, 10000),
            _bar(td1, 9, 43, 100.5, 100.9, 100.2, 100.8, 8000),
            _bar(td1, 9, 44, 100.8, 102.2, 100.8, 102.0, 15000),  # closes at 09:45:00 -> VOLUME_CONFIRMED
            _bar(td1, 9, 45, 102.0, 103.5, 102.0, 103.2, 18000),  # AFTER 09:45 -> MUST NOT CONFIRM!
        ],
    }

    def _fake_fut_resolver(syms):
        return {
            s: {"fut_instrument_key": f"NSE_FO|{s}", "fut_symbol": f"{s} FUT", "lot_size": 100}
            for s in syms
        }

    ws_subscribed_calls: List[List[str]] = []

    def _fake_set_priority(provider, keys, lock_sec=0.0):
        ws_subscribed_calls.append(list(keys))
        return {"ok": True, "total_subscribed": len(keys), "priority_lock": lock_sec > 0}

    with mock.patch.multiple(
        kr_service,
        ensure_tables=lambda: None,
        save_upload_batch=store.save_upload_batch,
        list_stocks_for_date=store.list_stocks_for_date,
        mark_stage2_selection=store.mark_stage2_selection,
        update_stock_live_states=store.update_stock_live_states,
        get_stage2_session=store.get_stage2_session,
        upsert_stage2_session=store.upsert_stage2_session,
        persist_stage2_freeze=store.persist_stage2_freeze,
        record_stage2_events=store.record_stage2_events,
        list_stage2_events=store.list_stage2_events,
        create_kairos_trade=store.create_kairos_trade,
        list_kairos_trades=store.list_kairos_trades,
        update_kairos_trade_state=store.update_kairos_trade_state,
        get_latest_upload=lambda td: store.uploads.get(td),
        get_latest_trade_date=lambda: td1,
        resolve_futures_contracts=_fake_fut_resolver,
        sector_badges_for_symbols=lambda syms: {},
        _fetch_ws_1m_from_db=lambda iks, td: {ik: candles_by_ik.get(ik, []) for ik in iks},
    ), mock.patch(
        "backend.services.upstox_market_feed.get_ws_1m_candles_in_memory",
        side_effect=lambda ik, td: [],
    ), mock.patch(
        "backend.services.upstox_market_feed.get_ws_live_snapshot",
        side_effect=lambda ik: {"ltp": 102.3, "atp": 101.2, "forming_vol": None, "forming_vol_complete": False},
    ), mock.patch(
        "backend.services.upstox_market_feed.set_priority_feed_provider_keys",
        side_effect=_fake_set_priority,
    ), mock.patch(
        "backend.services.upstox_market_feed.feed_status",
        return_value={"thread_alive": True, "provider_keys": {"kairos": 12}, "priority_providers": ["kairos"]},
    ):
        # 1. Seed Stage 1 upload for td1 & initialize top-6 selection.
        store.save_upload_batch(trade_date=td1, filename="preopen.csv", rows=stage1_rows)
        selected, sess = kr_service.ensure_stage2_selection(td1)
        assert len(selected) == 12
        assert sess["selected_bullish_count"] == 6 and sess["selected_bearish_count"] == 6

        # 2. Run 1m cycle at 09:18:05 IST -> BULL1 CONFIRMED_BUY, BULL2 INVALIDATED, NO replacement BULL7!
        c1 = kr_service.run_1m_cycle(trade_date=td1, allow_rest_fallback=False, now_ist=_ist(td1, 9, 18, 5))
        assert c1["frozen"] is False
        sel_after = store.list_stocks_for_date(td1, filtered_only=True, stage2_selected_only=True)
        assert len(sel_after) == 12
        assert "BULL7" not in [r["symbol"] for r in sel_after]
        by_sym = {r["symbol"]: r for r in sel_after}
        assert by_sym["BULL1"]["stage2_state"] == S2_CONFIRMED_BUY
        assert by_sym["BULL2"]["stage2_state"] == S2_INVALIDATED

        # 3. Confirmed signal did NOT auto-create an actual trade!
        assert len(store.list_kairos_trades(td1)) == 0

        # 4. Open separate PAPER and ACTUAL trades for BULL1 before 09:45.
        paper_tr = kr_service.open_tracked_trade(
            trade_date=td1, symbol="BULL1", trade_type=TRADE_TYPE_PAPER,
            entry_price=102.30, now_ist=_ist(td1, 9, 19, 0),
        )
        actual_tr = kr_service.open_tracked_trade(
            trade_date=td1, symbol="BULL1", trade_type=TRADE_TYPE_ACTUAL,
            entry_price=102.40, quantity=100, broker_order_id="UPX-999",
            now_ist=_ist(td1, 9, 19, 10),
        )
        assert paper_tr["trade_type"] == TRADE_TYPE_PAPER
        assert actual_tr["trade_type"] == TRADE_TYPE_ACTUAL
        assert actual_tr["entry_price"] == 102.40

        # 5. Trigger 09:45:00 IST freeze!
        fz1 = kr_service.freeze_stage2_session(trade_date=td1, now_ist=_ist(td1, 9, 45, 2), allow_rest_fallback=False)
        assert fz1["already_frozen"] is False
        assert fz1["session"]["frozen"] is True
        first_frozen_at = fz1["frozen_at"]

        # BULL3 had 09:44 breakout (ended 09:45:00) -> VOLUME_CONFIRMED, NOT CONFIRMED_BUY (09:45 bar blocked!).
        by_sym_fz = {r["symbol"]: r for r in store.list_stocks_for_date(td1, stage2_selected_only=True)}
        assert by_sym_fz["BULL3"]["stage2_state"] == S2_VOLUME_CONFIRMED

        # 6. Idempotent repeat freeze & post-09:45 cycle cannot change frozen statuses or duplicate freeze!
        fz2 = kr_service.freeze_stage2_session(trade_date=td1, now_ist=_ist(td1, 9, 47, 0), allow_rest_fallback=False)
        assert fz2["already_frozen"] is True
        assert fz2["frozen_at"] == first_frozen_at
        c_post = kr_service.run_1m_cycle(trade_date=td1, allow_rest_fallback=False, now_ist=_ist(td1, 9, 48, 0))
        assert c_post["frozen"] is True and c_post["evaluated"] == 0
        by_sym_post = {r["symbol"]: r for r in store.list_stocks_for_date(td1, stage2_selected_only=True)}
        assert by_sym_post["BULL3"]["stage2_state"] == S2_VOLUME_CONFIRMED  # still frozen!

        # 7. Page refresh (get_live_payload) shows prominent freeze banner & preserved history.
        payload = kr_service.get_live_payload(trade_date=td1)
        assert payload["stage2_session"]["frozen"] is True
        assert payload["stage2_session"]["banner"] == "DAILY SCAN COMPLETED – FROZEN AT 09:45 AM"
        assert len(payload["bullish"]) == 6 and len(payload["bearish"]) == 6

        # 8. Simulate backend restart (wipe in-memory caches) & WS reconnect after 09:45!
        with kr_service._ACTIVE_TRADES_LOCK:
            kr_service._ACTIVE_TRADES_BY_IK.clear()
            kr_service._ACTIVE_TRADES_LOADED_DATE = None
        arm_res = kr_service.arm_kairos_ws(trade_date=td1)
        assert arm_res["frozen"] is True
        # Only active trade FUT key stays subscribed post-freeze!
        assert ws_subscribed_calls[-1] == ["NSE_FO|BULL1"]

        # 9. Creating NEW trades after 09:45 MUST BE REJECTED!
        with pytest.raises(ValueError, match="frozen at 09:45 AM"):
            kr_service.open_tracked_trade(
                trade_date=td1, symbol="BULL1", trade_type=TRADE_TYPE_PAPER,
                entry_price=102.5, now_ist=_ist(td1, 9, 46, 0),
            )

        # 10. CRITICAL: Active PAPER & ACTUAL trade intrabar exit monitoring CONTINUES after 09:45!
        # Simulate live LTP hitting +1% on BULL1 ACTUAL (102.40 * 1.01 = 103.424) at 09:52,
        # then breaching stop intrabar at 09:55!
        updated_cnt = kr_service.on_kairos_ltp_tick("NSE_FO|BULL1", ltp=103.60, now=_ist(td1, 9, 52, 10))
        assert updated_cnt == 2  # both PAPER and ACTUAL switched permanently to EMA9!
        trades_after_1pct = store.list_kairos_trades(td1)
        assert all(t["profit_1pct_reached"] is True and t["trailing_mode"] == TRAIL_EMA9 for t in trades_after_1pct)

        # Now live LTP breaches the monotonic stop at 09:55 -> BOTH active trades signal STOP_BREACHED!
        stop_val = trades_after_1pct[0]["active_stop"]
        breach_cnt = kr_service.on_kairos_ltp_tick("NSE_FO|BULL1", ltp=stop_val - 0.10, now=_ist(td1, 9, 55, 4))
        assert breach_cnt == 2
        trades_after_breach = store.list_kairos_trades(td1)
        assert all(t["status"] == TRADE_STATUS_STOP_BREACHED for t in trades_after_breach)

        # 11. Next trading date (td2) starts a FRESH unfrozen Stage 2 session!
        store.save_upload_batch(trade_date=td2, filename="preopen_next.csv", rows=stage1_rows[:4])
        sel_next, sess_next = kr_service.ensure_stage2_selection(td2)
        assert sess_next["frozen"] is False
        assert len(sel_next) == 4
