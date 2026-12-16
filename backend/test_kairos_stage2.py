"""Acceptance tests for TWCTO KAIROS Stage 2 four-confirmation refinement.

Covers Tests A–I from the Stage 2 strategy refinement prompt:
  A/B/C Bullish C4 qualify / delayed / reject
  D/E   Bearish C4 qualify / delayed
  F     Confirmation 3 replenishment
  G     Opening candle strength (quality only)
  H     Favourable-candle trailing stop + EMA5/EMA9
  I     09:45 freeze + post-freeze trade monitoring
Plus Dec 11 2026 historical scenario reporting when fixture data is available.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest import mock

import pytest
import pytz

from backend.services.kairos import service as kr_service
from backend.services.kairos.config import (
    BIAS_BEARISH,
    BIAS_BULLISH,
    MAX_STAGE2_CANDIDATES_PER_SIDE,
    OPEN_STRENGTH_NONE,
    OPEN_STRENGTH_OPEN_EQ_HIGH,
    OPEN_STRENGTH_OPEN_EQ_LOW,
    S2_CONFIRMED_BUY,
    S2_CONFIRMED_SELL,
    S2_DROPPED_CONFIRMATION_3,
    S2_DROPPED_CONFIRMATION_4,
    S2_FROZEN,
    S2_PREOPEN_QUALIFIED,
    S2_WAITING_FOR_CONFIRMATION_4,
    TRADE_STATUS_ACTIVE,
    TRADE_STATUS_STOP_BREACHED,
    TRAIL_EMA9,
    TRAIL_FAVOURABLE_CANDLE,
)
from backend.services.kairos.engine import (
    compute_monotonic_stop,
    evaluate_stage2,
    evaluate_trade_intrabar_tick,
    fill_stage2_display_slots,
    next_reserve_candidates,
    occupies_stage2_display_slot,
    opening_candle_strength,
    prices_equal,
    rank_stage1_candidates,
    select_stage2_candidates_from_rows,
    update_trade_on_completed_bar,
)

IST = pytz.timezone("Asia/Kolkata")
FIXTURE_PATH = Path(__file__).parent / "tests" / "fixtures" / "kairos_2026_12_10_replay.json"
FIXTURE_DEC11 = Path(__file__).parent / "tests" / "fixtures" / "kairos_2026_12_11_replay.json"


def _ist(d: date, hh: int, mm: int, ss: int = 0) -> datetime:
    return IST.localize(datetime(d.year, d.month, d.day, hh, mm, ss))


def _bar(d: date, hh: int, mm: int, o: float, h: float, l: float, c: float, v: Optional[float] = 1000.0) -> Dict[str, Any]:
    """Synthetic official bar for unit tests — always tagged ``rest_v3`` (production fail-closed)."""
    return {
        "timestamp": _ist(d, hh, mm, 0).isoformat(),
        "open": o,
        "high": h,
        "low": l,
        "close": c,
        "volume": v,
        "candle_source": "rest_v3",
        "candle_complete": True,
    }


def _bull_bars_pass_c4_at_0916(d: date) -> List[Dict[str, Any]]:
    """Green 09:15 + 09:16 close above 09:15 high."""
    return [
        _bar(d, 9, 15, 100.0, 101.0, 99.5, 100.8, 5000),  # green, high=101
        _bar(d, 9, 16, 100.9, 102.0, 100.7, 101.5, 4000),  # close > 101
    ]


def _bull_bars_pass_c4_at_0917(d: date) -> List[Dict[str, Any]]:
    return [
        _bar(d, 9, 15, 100.0, 101.0, 99.5, 100.8, 5000),
        _bar(d, 9, 16, 100.9, 101.2, 100.5, 100.7, 3000),  # fails C4
        _bar(d, 9, 17, 100.8, 102.5, 100.6, 101.8, 3500),  # close > 101
    ]


def _bull_bars_fail_c4(d: date) -> List[Dict[str, Any]]:
    return [
        _bar(d, 9, 15, 100.0, 101.0, 99.5, 100.8, 5000),
        _bar(d, 9, 16, 100.9, 101.2, 100.5, 100.7, 3000),
        _bar(d, 9, 17, 100.6, 100.9, 100.2, 100.5, 2800),
        _bar(d, 9, 18, 100.5, 103.0, 100.4, 102.5, 4000),  # too late for C4
    ]


def _bear_bars_pass_c4_at_0916(d: date) -> List[Dict[str, Any]]:
    return [
        _bar(d, 9, 15, 100.0, 100.5, 98.5, 99.0, 5000),  # red, low=98.5
        _bar(d, 9, 16, 98.8, 99.0, 97.5, 98.0, 4000),  # close < 98.5
    ]


def _bear_bars_pass_c4_at_0917(d: date) -> List[Dict[str, Any]]:
    return [
        _bar(d, 9, 15, 100.0, 100.5, 98.5, 99.0, 5000),
        _bar(d, 9, 16, 98.9, 99.2, 98.6, 98.8, 3000),  # fails
        _bar(d, 9, 17, 98.7, 98.9, 97.0, 97.5, 3500),  # close < 98.5
    ]


# ---------------------------------------------------------------------------
# Tests A–E: Four confirmations
# ---------------------------------------------------------------------------

def test_a_bullish_qualification_c4_at_0916():
    td = date(2026, 12, 11)
    res = evaluate_stage2(
        BIAS_BULLISH,
        _bull_bars_pass_c4_at_0916(td),
        session_date=td,
        now_ist=_ist(td, 9, 17, 0),
    )
    assert res["confirmation_3"] == "PASS"
    assert res["confirmation_4"] == "PASS"
    assert res["stage2_state"] == S2_CONFIRMED_BUY
    assert res["first_1m_color"] == "GREEN"
    assert res["signal_at"] == _ist(td, 9, 17, 0)


def test_b_delayed_bullish_qualification_c4_at_0917():
    td = date(2026, 12, 11)
    mid = evaluate_stage2(
        BIAS_BULLISH,
        _bull_bars_pass_c4_at_0917(td)[:2],
        session_date=td,
        now_ist=_ist(td, 9, 17, 0),
    )
    assert mid["stage2_state"] == S2_WAITING_FOR_CONFIRMATION_4
    assert mid["confirmation_4"] == "WAITING"

    res = evaluate_stage2(
        BIAS_BULLISH,
        _bull_bars_pass_c4_at_0917(td),
        session_date=td,
        now_ist=_ist(td, 9, 18, 0),
    )
    assert res["stage2_state"] == S2_CONFIRMED_BUY
    assert res["confirmation_4"] == "PASS"
    assert res["signal_at"] == _ist(td, 9, 18, 0)


def test_c_bullish_rejection_neither_0916_nor_0917():
    td = date(2026, 12, 11)
    res = evaluate_stage2(
        BIAS_BULLISH,
        _bull_bars_fail_c4(td),
        session_date=td,
        now_ist=_ist(td, 9, 19, 0),
    )
    assert res["confirmation_3"] == "PASS"
    assert res["confirmation_4"] == "FAIL"
    assert res["stage2_state"] == S2_DROPPED_CONFIRMATION_4
    assert "failed to close above opening high" in (res["stage2_reason"] or "").lower()
    assert occupies_stage2_display_slot(res) is True


def test_d_bearish_qualification_c4_at_0916():
    td = date(2026, 12, 11)
    res = evaluate_stage2(
        BIAS_BEARISH,
        _bear_bars_pass_c4_at_0916(td),
        session_date=td,
        now_ist=_ist(td, 9, 17, 0),
    )
    assert res["confirmation_3"] == "PASS"
    assert res["stage2_state"] == S2_CONFIRMED_SELL
    assert res["first_1m_color"] == "RED"


def test_e_delayed_bearish_qualification_c4_at_0917():
    td = date(2026, 12, 11)
    res = evaluate_stage2(
        BIAS_BEARISH,
        _bear_bars_pass_c4_at_0917(td),
        session_date=td,
        now_ist=_ist(td, 9, 18, 0),
    )
    assert res["stage2_state"] == S2_CONFIRMED_SELL
    assert res["confirmation_4"] == "PASS"


def test_confirmation_3_rejects_wrong_colour():
    td = date(2026, 12, 11)
    # Bullish with red 09:15
    red = [_bar(td, 9, 15, 100.0, 100.5, 98.0, 98.5, 2000)]
    res = evaluate_stage2(BIAS_BULLISH, red, session_date=td, now_ist=_ist(td, 9, 16, 0))
    assert res["stage2_state"] == S2_DROPPED_CONFIRMATION_3
    assert res["confirmation_3"] == "FAIL"
    assert "not green" in (res["stage2_reason"] or "").lower()


# ---------------------------------------------------------------------------
# Test F: Confirmation 3 replenishment
# ---------------------------------------------------------------------------

def test_f_confirmation_3_replenishment_no_duplicates_max_six():
    rows = []
    for i in range(1, 12):
        rows.append(
            {
                "symbol": f"BULL{i}",
                "bias": BIAS_BULLISH,
                "qty_ratio": 100.0 - i,
                "qty_ratio_infinite": False,
                "pct_change": 1.0,
            }
        )
    bulls, bears = select_stage2_candidates_from_rows(rows, max_per_side=6)
    assert len(bulls) == 6
    assert [b["symbol"] for b in bulls] == [f"BULL{i}" for i in range(1, 7)]
    assert all(b["stage1_rank"] == i for i, b in enumerate(bulls, start=1))

    ranked_bulls, _ = rank_stage1_candidates(rows)
    selected_syms = [b["symbol"] for b in bulls]
    # Simulate dropping BULL2 and BULL4 from C3 → promote next
    selected_syms_after_drop = ["BULL1", "BULL3", "BULL5", "BULL6"]  # 2 slots free
    nxt = next_reserve_candidates(
        ranked_bulls,
        already_selected_symbols=selected_syms,  # originally selected stay "used"
        limit=2,
    )
    # Reserve starts after BULL6 → BULL7, BULL8
    assert [n["symbol"] for n in nxt] == ["BULL7", "BULL8"]
    # No duplicates with already selected
    assert not set(n["symbol"] for n in nxt) & set(selected_syms)
    # Never more than 6 active after refill
    refilled = selected_syms_after_drop + [n["symbol"] for n in nxt]
    assert len(refilled) == 6
    assert len(set(refilled)) == 6

    # Progressive walk: C3 FAIL on BULL2 and BULL4 must be replaced from reserve.
    ranked, _ = rank_stage1_candidates(rows)
    c3 = {f"BULL{i}": "PASS" for i in range(1, 12)}
    c3["BULL2"] = "FAIL"
    c3["BULL4"] = "FAIL"
    c3["BULL7"] = "FAIL"  # next reserve also fails → skip to BULL8
    displayed, dropped = fill_stage2_display_slots(ranked, c3_outcome=c3, max_per_side=6)
    assert [d["symbol"] for d in displayed] == ["BULL1", "BULL3", "BULL5", "BULL6", "BULL8", "BULL9"]
    assert len(displayed) == 6
    assert len(set(d["symbol"] for d in displayed)) == 6
    assert "BULL2" not in [d["symbol"] for d in displayed]
    assert {d["symbol"] for d in dropped} >= {"BULL2", "BULL4", "BULL7"}
    assert all(occupies_stage2_display_slot(d) for d in displayed)
    assert all(not occupies_stage2_display_slot(d) for d in dropped)


# ---------------------------------------------------------------------------
# Test G: Opening candle strength
# ---------------------------------------------------------------------------

def test_g_opening_candle_strength_bullish_and_bearish():
    assert opening_candle_strength(bias=BIAS_BULLISH, open_px=100.0, high_px=101.0, low_px=100.0) == OPEN_STRENGTH_OPEN_EQ_LOW
    assert opening_candle_strength(bias=BIAS_BULLISH, open_px=100.0, high_px=101.0, low_px=99.5) == OPEN_STRENGTH_NONE
    assert opening_candle_strength(bias=BIAS_BEARISH, open_px=100.0, high_px=100.0, low_px=98.0) == OPEN_STRENGTH_OPEN_EQ_HIGH
    assert opening_candle_strength(bias=BIAS_BEARISH, open_px=100.0, high_px=100.5, low_px=98.0) == OPEN_STRENGTH_NONE
    # Tick-aware equality
    assert prices_equal(100.0, 100.02, tick=0.05) is True
    assert prices_equal(100.0, 100.10, tick=0.05) is False

    td = date(2026, 12, 11)
    # Open=Low still qualifies without being mandatory — green + C4 pass.
    bars = [
        _bar(td, 9, 15, 100.0, 101.0, 100.0, 100.8, 5000),  # open=low
        _bar(td, 9, 16, 100.9, 102.0, 100.7, 101.5, 4000),
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=td, now_ist=_ist(td, 9, 17, 0))
    assert res["opening_strength"] == OPEN_STRENGTH_OPEN_EQ_LOW
    assert "OPEN = LOW" in (res["opening_strength_label"] or "")
    assert res["stage2_state"] == S2_CONFIRMED_BUY

    # Open != Low still qualifies.
    bars2 = _bull_bars_pass_c4_at_0916(td)
    res2 = evaluate_stage2(BIAS_BULLISH, bars2, session_date=td, now_ist=_ist(td, 9, 17, 0))
    assert res2["opening_strength"] == OPEN_STRENGTH_NONE
    assert res2["stage2_state"] == S2_CONFIRMED_BUY


# ---------------------------------------------------------------------------
# Test H: Trailing stop
# ---------------------------------------------------------------------------

def test_h_trailing_stop_favourable_candle_and_ema():
    # BUY: green candle raises structural stop to its low; red does not loosen.
    tr = {
        "id": 1,
        "side": "BUY",
        "status": TRADE_STATUS_ACTIVE,
        "entry_price": 100.0,
        "active_stop": 99.0,
        "profit_1pct_reached": False,
        "peak_favorable_price": 100.0,
    }
    tr = update_trade_on_completed_bar(
        tr,
        ema_5=99.2,
        ema_9=98.5,
        prev_completed_1m_low=99.0,
        prev_completed_1m_high=101.0,
        completed_bar_open=100.0,
        completed_bar_high=101.5,
        completed_bar_low=99.8,
        completed_bar_close=101.2,  # green
    )
    assert tr["active_stop"] >= 99.8  # favourable candle low
    assert tr["status"] == TRADE_STATUS_ACTIVE

    stop_before_red = float(tr["active_stop"])
    tr = update_trade_on_completed_bar(
        tr,
        ema_5=99.3,
        ema_9=98.6,
        prev_completed_1m_low=98.0,
        prev_completed_1m_high=101.0,
        completed_bar_open=101.0,
        completed_bar_high=101.2,
        completed_bar_low=98.5,
        completed_bar_close=99.0,  # red — unfavourable; must NOT loosen
    )
    assert float(tr["active_stop"]) >= stop_before_red
    assert tr["status"] == TRADE_STATUS_ACTIVE

    # Intrabar breach generates EXIT alert only.
    tr, changed = evaluate_trade_intrabar_tick(tr, live_ltp=float(tr["active_stop"]) - 0.05)
    assert changed is True
    assert tr["status"] == TRADE_STATUS_STOP_BREACHED
    assert "BREACH" in (tr["exit_reason"] or "")

    # SELL stop only moves downwards.
    sell = {
        "id": 2,
        "side": "SELL",
        "status": TRADE_STATUS_ACTIVE,
        "entry_price": 100.0,
        "active_stop": 101.0,
        "profit_1pct_reached": False,
        "peak_favorable_price": 100.0,
    }
    sell = update_trade_on_completed_bar(
        sell,
        ema_5=100.5,
        ema_9=101.2,
        prev_completed_1m_low=98.0,
        prev_completed_1m_high=100.2,
        completed_bar_open=100.0,
        completed_bar_high=100.2,
        completed_bar_low=98.5,
        completed_bar_close=98.8,  # red favourable
    )
    assert sell["active_stop"] <= 100.2

    # After +1%, EMA9 remains in the stop candidate set.
    stop, src = compute_monotonic_stop(
        side="BUY",
        prev_stop=100.0,
        ema_5=99.0,
        ema_9=100.5,
        prev_completed_1m_low=99.5,
        prev_completed_1m_high=101.0,
        profit_1pct_reached=True,
        favourable_candle_stop=100.2,
    )
    assert stop == 100.5
    assert src in ("EMA9", TRAIL_EMA9, TRAIL_FAVOURABLE_CANDLE, "PRIOR_STOP")
    stop2, _ = compute_monotonic_stop(
        side="BUY",
        prev_stop=100.0,
        ema_5=99.0,
        ema_9=100.1,
        prev_completed_1m_low=99.5,
        prev_completed_1m_high=101.0,
        profit_1pct_reached=True,
        favourable_candle_stop=100.4,
    )
    assert stop2 == 100.4  # tighter of EMA9 and favourable candle


# ---------------------------------------------------------------------------
# Test I: Daily freeze
# ---------------------------------------------------------------------------

def test_i_daily_freeze_and_trade_monitoring_continues():
    td = date(2026, 12, 11)
    bars = _bull_bars_pass_c4_at_0916(td) + [_bar(td, 9, 44, 102.0, 103.0, 101.5, 102.5, 2000)]

    # Before freeze: confirmation allowed.
    pre = evaluate_stage2(BIAS_BULLISH, bars, session_date=td, now_ist=_ist(td, 9, 44, 30))
    assert pre["stage2_state"] == S2_CONFIRMED_BUY

    # Frozen preserves state; post-09:45 bars cannot create new transitions.
    frozen = evaluate_stage2(
        BIAS_BULLISH,
        bars + [_bar(td, 9, 50, 104.0, 105.0, 103.0, 104.5, 2000)],
        session_date=td,
        now_ist=_ist(td, 9, 51, 0),
        existing_state=pre,
        frozen=True,
    )
    assert frozen["stage2_state"] == S2_CONFIRMED_BUY
    assert frozen["events"] == []
    assert frozen["stage2_frozen"] is True

    waiting = evaluate_stage2(
        BIAS_BULLISH,
        [_bar(td, 9, 15, 100.0, 101.0, 99.5, 100.8, 5000)],
        session_date=td,
        now_ist=_ist(td, 9, 16, 0),
    )
    assert waiting["stage2_state"] == S2_WAITING_FOR_CONFIRMATION_4
    frozen_wait = evaluate_stage2(
        BIAS_BULLISH,
        [_bar(td, 9, 15, 100.0, 101.0, 99.5, 100.8, 5000)],
        session_date=td,
        now_ist=_ist(td, 9, 50, 0),
        existing_state=waiting,
        frozen=True,
    )
    assert frozen_wait["stage2_state"] == S2_FROZEN
    assert frozen_wait["stage2_frozen"] is True

    # Active trade monitoring still updates stops after freeze time.
    tr = {
        "id": 9,
        "side": "BUY",
        "status": TRADE_STATUS_ACTIVE,
        "entry_price": 101.5,
        "active_stop": 100.0,
        "profit_1pct_reached": False,
        "peak_favorable_price": 101.5,
    }
    tr = update_trade_on_completed_bar(
        tr,
        ema_5=101.0,
        ema_9=100.5,
        prev_completed_1m_low=100.8,
        prev_completed_1m_high=103.0,
        completed_bar_open=101.0,
        completed_bar_high=103.0,
        completed_bar_low=100.9,
        completed_bar_close=102.5,
        now_ist=_ist(td, 10, 0, 0),
    )
    assert tr["status"] == TRADE_STATUS_ACTIVE
    assert tr["active_stop"] is not None


def test_initial_state_is_preopen_qualified_before_0915():
    td = date(2026, 12, 11)
    res = evaluate_stage2(BIAS_BULLISH, [], session_date=td, now_ist=_ist(td, 9, 15, 30))
    assert res["stage2_state"] == S2_PREOPEN_QUALIFIED
    assert res["confirmation_3"] == "WAITING"
    assert res["confirmation_4"] == "WAITING"


def test_select_top_ten_and_rank_reserve_pool():
    rows = [
        {"symbol": f"S{i}", "bias": BIAS_BULLISH if i <= 8 else BIAS_BEARISH, "qty_ratio": 50 - i, "qty_ratio_infinite": False}
        for i in range(1, 12)
    ]
    bulls, bears = select_stage2_candidates_from_rows(rows)
    # 8 bullish qualify; cap is 10 so all 8 are selected (never padded).
    assert len(bulls) == 8
    assert len(bulls) <= MAX_STAGE2_CANDIDATES_PER_SIDE
    assert len(bears) == 3  # only 3 bearish in fixture set? i=9,10,11 → 3
    ranked_b, ranked_s = rank_stage1_candidates(rows)
    assert len(ranked_b) == 8
    assert ranked_b[0]["stage1_rank"] == 1
    assert ranked_b[-1]["stage1_rank"] == 8


# ---------------------------------------------------------------------------
# Historical scenario reporting (10 Dec fixture + optional 11 Dec)
# ---------------------------------------------------------------------------

def _tag_fixture_bars(bars: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Historical JSON fixtures predate source tags — tag as rest_v3 at the test boundary only."""
    out = []
    for b in bars or []:
        row = dict(b)
        row.setdefault("candle_source", "rest_v3")
        row.setdefault("candle_complete", True)
        out.append(row)
    return out


def test_replay_2026_12_10_reports_four_confirmation_outcomes():
    """Apply exact four-confirmation rules to 10 Dec 2026 fixture; report actual results."""
    data = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    td = date(2026, 12, 10)
    results = {}
    for sym, bias in (("MOTHERSON", BIAS_BULLISH), ("BIOCON", BIAS_BEARISH), ("NHPC", BIAS_BULLISH)):
        res = evaluate_stage2(
            bias,
            _tag_fixture_bars(data[sym]["bars"]),
            session_date=td,
            now_ist=_ist(td, 9, 45, 0),
        )
        results[sym] = {
            "state": res["stage2_state"],
            "c3": res.get("confirmation_3"),
            "c4": res.get("confirmation_4"),
            "color": res.get("first_1m_color"),
            "strength": res.get("opening_strength"),
            "reason": res.get("stage2_reason"),
            "or_high": res.get("first_1m_high"),
            "or_low": res.get("first_1m_low"),
            "or_open": res.get("first_1m_open"),
            "or_close": res.get("first_1m_close"),
        }
    # Persist outcomes as assertions that are informative, not forced-to-qualify.
    assert results["MOTHERSON"]["color"] in ("GREEN", "RED", "NEUTRAL")
    assert results["MOTHERSON"]["state"] in {
        S2_CONFIRMED_BUY,
        S2_DROPPED_CONFIRMATION_3,
        S2_DROPPED_CONFIRMATION_4,
        S2_WAITING_FOR_CONFIRMATION_4,
        S2_PREOPEN_QUALIFIED,
    }
    assert results["BIOCON"]["state"] in {
        S2_CONFIRMED_SELL,
        S2_DROPPED_CONFIRMATION_3,
        S2_DROPPED_CONFIRMATION_4,
        S2_WAITING_FOR_CONFIRMATION_4,
        S2_PREOPEN_QUALIFIED,
    }
    # Printable summary for delivery report (pytest -s).
    print("\n=== 10 Dec 2026 four-confirmation replay ===")
    for sym, info in results.items():
        print(f"{sym}: {info}")


@pytest.mark.skipif(not FIXTURE_DEC11.exists(), reason="11 Dec 2026 historical fixture not available")
def test_replay_2026_12_11_hindpetro_techm_wipro_kalyankjil():
    data = json.loads(FIXTURE_DEC11.read_text(encoding="utf-8"))
    td = date(2026, 12, 11)
    cases = (
        ("HINDPETRO", BIAS_BULLISH),
        ("TECHM", BIAS_BEARISH),
        ("WIPRO", BIAS_BEARISH),
        ("KALYANKJIL", BIAS_BEARISH),
    )
    print("\n=== 11 Dec 2026 four-confirmation replay ===")
    for sym, bias in cases:
        bars = _tag_fixture_bars(data[sym]["bars"])
        res = evaluate_stage2(bias, bars, session_date=td, now_ist=_ist(td, 9, 45, 0))
        print(
            f"{sym}: state={res['stage2_state']} c3={res.get('confirmation_3')} "
            f"c4={res.get('confirmation_4')} color={res.get('first_1m_color')} "
            f"OHLC={res.get('first_1m_open')}/{res.get('first_1m_high')}/"
            f"{res.get('first_1m_low')}/{res.get('first_1m_close')} "
            f"reason={res.get('stage2_reason')}"
        )
        assert res["stage2_state"]  # always returns a state; never force qualification


# ---------------------------------------------------------------------------
# Freeze lifecycle smoke (service-level, with fake store)
# ---------------------------------------------------------------------------

class _FakeKairosStore:
    def __init__(self) -> None:
        self.stocks: Dict[str, Dict[str, Any]] = {}
        self.session: Optional[Dict[str, Any]] = None
        self.trades: List[Dict[str, Any]] = []
        self.events: List[Dict[str, Any]] = []
        self._trade_id = 0

    def list_selected(self, td: date) -> List[Dict[str, Any]]:
        return [dict(v) for v in self.stocks.values() if v.get("stage2_selected")]


def test_no_live_broker_orders_in_engine_or_service_surface():
    """Sanity: Stage 2 code paths never place broker orders (decision-support only)."""
    import inspect

    engine_src = Path(__file__).parent / "services" / "kairos" / "engine.py"
    service_src = Path(__file__).parent / "services" / "kairos" / "service.py"
    for path in (engine_src, service_src):
        text = path.read_text(encoding="utf-8")
        assert "place_order" not in text
        assert "placeOrder" not in text
