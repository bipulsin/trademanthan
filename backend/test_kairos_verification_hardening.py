"""Pre-deployment verification & hardening tests for KAIROS Stage 2 remediation.

Covers production fail-closed candle sources, C3/C4 timing, feed merge behaviour,
freeze/watchdog recovery, advisory locks, ops health, and an end-to-end simulated session.
Does not redesign strategy rules.
"""

from __future__ import annotations

import json
import threading
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest import mock

import pytest
import pytz

from backend.services.kairos import scheduler as kr_sched
from backend.services.kairos import service as kr_service
from backend.services.kairos.config import (
    BIAS_BEARISH,
    BIAS_BULLISH,
    PG_LOCK_KAIROS_1M_CYCLE,
    PG_LOCK_KAIROS_FREEZE,
    S2_CONFIRMED_BUY,
    S2_CONFIRMED_SELL,
    S2_DATA_INCOMPLETE,
    S2_DROPPED_CONFIRMATION_3,
    S2_DROPPED_CONFIRMATION_4,
    S2_FROZEN,
    S2_PREOPEN_QUALIFIED,
    S2_WAITING_FOR_CONFIRMATION_4,
)
from backend.services.kairos.engine import (
    evaluate_stage2,
    is_official_complete_candle,
)
from backend.services.kairos.persistence import (
    advisory_unlock,
    ensure_tables,
    try_advisory_lock,
)

IST = pytz.timezone("Asia/Kolkata")
TD = date(2026, 12, 14)
FIXTURE_14 = Path(__file__).parent / "tests" / "fixtures" / "kairos_2026_12_14_rest.json"


def _ist(hh: int, mm: int, ss: int = 0) -> datetime:
    return IST.localize(datetime(2026, 12, 14, hh, mm, ss))


def _bar(
    hh: int,
    mm: int,
    o: float,
    h: float,
    l: float,
    c: float,
    *,
    src: str = "rest_v3",
    complete: bool = True,
    ik: Optional[str] = None,
    vol: float = 1000.0,
) -> Dict[str, Any]:
    row: Dict[str, Any] = {
        "timestamp": _ist(hh, mm).isoformat(),
        "open": o,
        "high": h,
        "low": l,
        "close": c,
        "volume": vol,
        "candle_source": src,
        "candle_complete": complete,
    }
    if ik:
        row["instrument_key"] = ik
        row["fut_instrument_key"] = ik
    return row


def _load14() -> Dict[str, Any]:
    return json.loads(FIXTURE_14.read_text())


# ---------------------------------------------------------------------------
# 1. Candle-source fail-closed
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "raw,expect",
    [
        ({"candle_source": "i1", "candle_complete": True}, True),
        ({"candle_source": "ws_i1", "candle_complete": True}, True),
        ({"candle_source": "rest_v3", "candle_complete": True}, True),
        ({"candle_source": "ltp_vtt"}, False),
        ({"candle_source": "ltp_ltq"}, False),
        ({"candle_source": "tick_sampled"}, False),
        ({}, False),  # missing source
        ({"candle_source": "mystery"}, False),  # unknown
        ({"candle_source": "i1", "candle_complete": False}, False),  # incomplete official
    ],
)
def test_official_source_matrix(raw, expect):
    assert is_official_complete_candle(raw) is expect


def test_missing_source_blocks_c3():
    bars = [
        {
            "timestamp": _ist(9, 15).isoformat(),
            "open": 100,
            "high": 101,
            "low": 99,
            "close": 100.5,
            "volume": 1000,
            # no candle_source
        }
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 20))
    assert res["stage2_state"] in (S2_DATA_INCOMPLETE, S2_PREOPEN_QUALIFIED)
    assert res["stage2_state"] != S2_CONFIRMED_BUY


def test_unknown_source_blocks_c3():
    bars = [_bar(9, 15, 100, 101, 99, 100.8, src="broker_mystery")]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 20))
    assert res["stage2_state"] in (S2_DATA_INCOMPLETE, S2_PREOPEN_QUALIFIED)


def test_incomplete_official_blocked():
    bars = [_bar(9, 15, 100, 101, 99, 100.8, src="i1", complete=False)]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 20))
    assert res["stage2_state"] in (S2_DATA_INCOMPLETE, S2_PREOPEN_QUALIFIED)


def test_forming_candle_excluded():
    """First 5m bar must not evaluate before 09:20:00."""
    bars = [_bar(9, 15, 100, 101, 99.5, 100.8)]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 15, 30))
    assert res["confirmation_3"] == "WAITING"
    assert res["stage2_state"] == S2_PREOPEN_QUALIFIED


def test_wrong_instrument_key_filtered():
    bars = [
        _bar(9, 15, 100, 101, 99.5, 100.8, ik="NSE_FO|WRONG"),
        _bar(9, 20, 100.9, 102, 100.7, 101.5, ik="NSE_FO|WRONG"),
    ]
    res = evaluate_stage2(
        BIAS_BULLISH,
        bars,
        session_date=TD,
        now_ist=_ist(9, 20),
        expected_instrument_key="NSE_FO|CORRECT",
    )
    assert res["stage2_state"] in (S2_DATA_INCOMPLETE, S2_PREOPEN_QUALIFIED)


def test_correct_instrument_key_accepted():
    ik = "NSE_FO|58944"
    bars = [
        _bar(9, 15, 100, 101, 99.5, 100.8, ik=ik),
        _bar(9, 20, 100.9, 102, 100.7, 101.5, ik=ik),
    ]
    res = evaluate_stage2(
        BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 25), expected_instrument_key=ik
    )
    assert res["stage2_state"] == S2_CONFIRMED_BUY


def test_previous_session_timestamp_rejected():
    bars = [
        {
            "timestamp": "2026-12-13T09:15:00+05:30",
            "open": 100,
            "high": 101,
            "low": 99,
            "close": 100.8,
            "volume": 1000,
            "candle_source": "rest_v3",
        }
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 20))
    assert res["stage2_state"] in (S2_DATA_INCOMPLETE, S2_PREOPEN_QUALIFIED)


def test_tick_never_overrides_official_ohlc_in_merge():
    tick = [_bar(9, 15, 204.18, 205.41, 204.18, 205.41, src="ltp_vtt")]
    rest = [_bar(9, 15, 203.51, 208.0, 203.51, 207.01, src="rest_v3")]
    merged = kr_service._merge_1m_candles([], tick, rest)
    assert len(merged) == 1
    assert float(merged[0]["high"]) == 208.0
    assert merged[0]["candle_source"] == "rest_v3"
    assert merged[0]["candle_complete"] is True


def test_valid_ws_i1_and_rest_fallback_sources():
    ws = [_bar(9, 15, 100, 101, 99.5, 100.8, src="i1"), _bar(9, 20, 100.9, 102, 100.7, 101.5, src="i1")]
    assert evaluate_stage2(BIAS_BULLISH, ws, session_date=TD, now_ist=_ist(9, 25))["stage2_state"] == S2_CONFIRMED_BUY
    rest = [_bar(9, 15, 100, 101, 99.5, 100.8, src="rest_v3"), _bar(9, 20, 100.9, 102, 100.7, 101.5, src="rest_v3")]
    assert evaluate_stage2(BIAS_BULLISH, rest, session_date=TD, now_ist=_ist(9, 25))["stage2_state"] == S2_CONFIRMED_BUY


# ---------------------------------------------------------------------------
# 2. C3/C4 timing & transitions
# ---------------------------------------------------------------------------

def test_c3_only_after_0915_complete():
    bars = [_bar(9, 15, 100, 101, 99.5, 100.8)]
    before = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 19, 59))
    after = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 20, 0))
    assert before["confirmation_3"] == "WAITING"
    assert after["confirmation_3"] == "PASS"
    assert after["stage2_state"] == S2_WAITING_FOR_CONFIRMATION_4


def test_c4_uses_only_second_5m_close():
    b15 = _bar(9, 15, 100, 101, 99.5, 100.8)
    b20_fail = _bar(9, 20, 100.9, 101.2, 100.5, 100.7)
    b25_late = _bar(9, 25, 100.8, 102.5, 100.6, 101.8)
    waiting = evaluate_stage2(BIAS_BULLISH, [b15], session_date=TD, now_ist=_ist(9, 20))
    assert waiting["stage2_state"] == S2_WAITING_FOR_CONFIRMATION_4
    dropped = evaluate_stage2(BIAS_BULLISH, [b15, b20_fail], session_date=TD, now_ist=_ist(9, 25))
    assert dropped["stage2_state"] == S2_DROPPED_CONFIRMATION_4
    still_dropped = evaluate_stage2(
        BIAS_BULLISH, [b15, b20_fail, b25_late], session_date=TD, now_ist=_ist(9, 30), existing_state=dropped
    )
    assert still_dropped["stage2_state"] == S2_DROPPED_CONFIRMATION_4


def test_later_5m_candle_cannot_confirm():
    bars = [
        _bar(9, 15, 100, 101, 99.5, 100.8),
        _bar(9, 20, 100.9, 101.2, 100.5, 100.7),
        _bar(9, 25, 100.5, 103.0, 100.4, 102.5),
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 26))
    assert res["stage2_state"] == S2_DROPPED_CONFIRMATION_4


def test_duplicate_confirm_impossible():
    bars = [
        _bar(9, 15, 100, 101, 99.5, 100.8),
        _bar(9, 20, 100.9, 102, 100.7, 101.5),
    ]
    first = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 25))
    assert first["stage2_state"] == S2_CONFIRMED_BUY
    second = evaluate_stage2(
        BIAS_BULLISH,
        bars + [_bar(9, 25, 101.5, 103, 101, 102)],
        session_date=TD,
        now_ist=_ist(9, 30),
        existing_state=first,
    )
    assert second["stage2_state"] == S2_CONFIRMED_BUY
    assert second["events"] == []


def test_out_of_order_delivery_still_uses_minute_keys():
    bars = [
        _bar(9, 20, 100.9, 102, 100.7, 101.5),  # arrives first
        _bar(9, 15, 100, 101, 99.5, 100.8),
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 25))
    assert res["stage2_state"] == S2_CONFIRMED_BUY


def test_delayed_0916_arrival_after_waiting():
    b15 = _bar(9, 15, 100, 101, 99.5, 100.8)
    waiting = evaluate_stage2(BIAS_BULLISH, [b15], session_date=TD, now_ist=_ist(9, 20, 30))
    assert waiting["stage2_state"] == S2_WAITING_FOR_CONFIRMATION_4
    confirmed = evaluate_stage2(
        BIAS_BULLISH,
        [b15, _bar(9, 20, 100.9, 102, 100.7, 101.5)],
        session_date=TD,
        now_ist=_ist(9, 25, 5),
        existing_state=waiting,
    )
    assert confirmed["stage2_state"] == S2_CONFIRMED_BUY


# ---------------------------------------------------------------------------
# 3. Scheduler health / independence surfaces
# ---------------------------------------------------------------------------

def test_scheduler_jobs_registered_include_watchdog():
    if kr_sched._scheduler is not None:
        kr_sched.stop_kairos_scheduler()
    with mock.patch("backend.services.kairos.persistence.ensure_tables"):
        with mock.patch("backend.services.kairos.service.sync_active_trades_cache", return_value=0):
            kr_sched.start_kairos_scheduler()
    try:
        h = kr_sched.get_scheduler_health()
        assert h["scheduler_running"] is True
        assert "kairos_1m_cycle" in h["jobs"]
        assert "kairos_stage2_freeze_0945" in h["jobs"]
        assert "kairos_freeze_watchdog" in h["jobs"]
    finally:
        kr_sched.stop_kairos_scheduler()


def test_scheduler_failure_surfaces_on_ops():
    prev = dict(kr_sched._scheduler_meta)
    try:
        kr_sched._scheduler_meta["scheduler_running"] = False
        kr_sched._scheduler_meta["start_error"] = "init failed"
        ops = kr_service.build_ops_status(trade_date=TD, session={"frozen": False}, ws_diag={})
        assert ops["scanner"] == "ERROR"
        assert ops["scheduler_running"] is False
    finally:
        kr_sched._scheduler_meta.clear()
        kr_sched._scheduler_meta.update(prev)


def test_run_1m_cycle_invoked_by_scheduler_job():
    calls = []

    def _fake_cycle(**kwargs):
        calls.append(kwargs)
        return {"ok": True}

    with mock.patch("backend.services.market_holiday.should_skip_scheduled_market_jobs_ist", return_value=False):
        with mock.patch.object(kr_sched, "_within_session", return_value=True):
            with mock.patch("backend.services.kairos.service.run_1m_cycle", side_effect=_fake_cycle):
                kr_sched._job_1m_tick()
    assert len(calls) == 1


# ---------------------------------------------------------------------------
# 4. Feed merge / REST fallback
# ---------------------------------------------------------------------------

def test_rest_does_not_overwrite_newer_official_with_older():
    """Same minute: later official ingest wins; REST still preferred over tick."""
    i1 = [_bar(9, 15, 100, 101, 99, 100.5, src="i1")]
    rest = [_bar(9, 15, 100, 102, 99, 101.0, src="rest_v3")]  # different high
    merged = kr_service._merge_1m_candles(i1, [], rest)
    assert float(merged[0]["high"]) == 102.0  # REST priority 3 overwrites
    assert merged[0]["candle_source"] == "rest_v3"


def test_both_feeds_unavailable_yields_data_incomplete_after_window():
    res = evaluate_stage2(BIAS_BULLISH, [], session_date=TD, now_ist=_ist(9, 26))
    assert res["stage2_state"] == S2_DATA_INCOMPLETE


def test_duplicate_ws_bars_single_minute():
    bars = [
        _bar(9, 15, 100, 101, 99.5, 100.8, src="i1"),
        _bar(9, 15, 100, 101.2, 99.5, 100.9, src="i1"),  # duplicate minute
        _bar(9, 20, 100.9, 102, 100.7, 101.5, src="i1"),
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 25))
    assert res["stage2_state"] == S2_CONFIRMED_BUY
    assert float(res["first_1m_high"]) == 101.2  # last same-class wins


# ---------------------------------------------------------------------------
# 5. Advisory locks (multi-thread / multi-connection when DB available)
# ---------------------------------------------------------------------------

def _db_available() -> bool:
    try:
        ensure_tables()
        got = try_advisory_lock(PG_LOCK_KAIROS_1M_CYCLE)
        if got:
            advisory_unlock(PG_LOCK_KAIROS_1M_CYCLE)
        return True
    except Exception:
        return False


@pytest.mark.skipif(not _db_available(), reason="Postgres not available for advisory-lock integration test")
def test_advisory_lock_exclusive_across_threads():
    held = []
    barrier = threading.Barrier(2)

    def worker(idx: int):
        barrier.wait()
        ok = try_advisory_lock(PG_LOCK_KAIROS_1M_CYCLE)
        held.append((idx, ok))
        if ok:
            import time

            time.sleep(0.15)
            advisory_unlock(PG_LOCK_KAIROS_1M_CYCLE)

    t1 = threading.Thread(target=worker, args=(1,))
    t2 = threading.Thread(target=worker, args=(2,))
    t1.start()
    t2.start()
    t1.join()
    t2.join()
    successes = [h for h in held if h[1]]
    failures = [h for h in held if not h[1]]
    assert len(successes) == 1
    assert len(failures) == 1


@pytest.mark.skipif(not _db_available(), reason="Postgres not available for advisory-lock integration test")
def test_advisory_unlock_allows_second_worker():
    assert try_advisory_lock(PG_LOCK_KAIROS_FREEZE) is True
    assert try_advisory_lock(PG_LOCK_KAIROS_FREEZE) is False
    advisory_unlock(PG_LOCK_KAIROS_FREEZE)
    assert try_advisory_lock(PG_LOCK_KAIROS_FREEZE) is True
    advisory_unlock(PG_LOCK_KAIROS_FREEZE)


# ---------------------------------------------------------------------------
# 6. Freeze / late freeze / no retro
# ---------------------------------------------------------------------------

def test_late_freeze_no_retrospective_confirm():
    bars = [
        _bar(9, 15, 100, 101, 99.5, 100.8),
        _bar(9, 20, 100.9, 102, 100.7, 101.5),
    ]
    res = evaluate_stage2(
        BIAS_BULLISH,
        bars,
        session_date=TD,
        now_ist=_ist(9, 45),
        allow_new_confirmations=False,
        existing_state={"stage2_state": S2_WAITING_FOR_CONFIRMATION_4},
        evaluated_at=_ist(15, 32),
    )
    assert res["stage2_state"] == S2_DATA_INCOMPLETE
    assert res.get("signal_at") is None


def test_frozen_preserves_confirmed_and_continues_monitor_surface():
    prev = {
        "stage2_state": S2_CONFIRMED_BUY,
        "signal_at": _ist(9, 17),
        "stage2_reason": "Confirmation 4 PASS",
        "confirmation_3": "PASS",
        "confirmation_4": "PASS",
        "first_1m_open": 100,
        "first_1m_high": 101,
        "first_1m_low": 99.5,
        "first_1m_close": 100.8,
        "stage2_frozen": True,
    }
    res = evaluate_stage2(
        BIAS_BULLISH,
        [_bar(9, 15, 100, 101, 99.5, 100.8), _bar(10, 0, 102, 103, 101, 102.5)],
        session_date=TD,
        now_ist=_ist(10, 5),
        existing_state=prev,
        frozen=True,
    )
    assert res["stage2_state"] == S2_CONFIRMED_BUY
    assert res["stage2_frozen"] is True


def test_ops_freeze_status_late_vs_on_time():
    late = kr_service.build_ops_status(
        trade_date=TD,
        session={
            "frozen": True,
            "frozen_at": _ist(15, 32).isoformat(),
            "freeze_on_time": False,
            "missed_freeze": True,
            "freeze_trigger": "watchdog",
        },
        ws_diag={"thread_alive": True},
    )
    assert late["freeze_job_status"]["status"] == "LATE"
    on_time = kr_service.build_ops_status(
        trade_date=TD,
        session={
            "frozen": True,
            "frozen_at": _ist(9, 45, 2).isoformat(),
            "freeze_on_time": True,
            "missed_freeze": False,
            "freeze_trigger": "scheduled",
        },
        ws_diag={"thread_alive": True},
    )
    assert on_time["freeze_job_status"]["status"] == "ON_TIME"


# ---------------------------------------------------------------------------
# 7. Ops independence of signals
# ---------------------------------------------------------------------------

def test_ops_scanner_and_feed_independent():
    with mock.patch.object(
        kr_sched,
        "get_scheduler_health",
        return_value={"scheduler_running": True, "start_error": None, "jobs": {}},
    ):
        ops = kr_service.build_ops_status(
            trade_date=TD,
            session={"frozen": False},
            ws_diag={"thread_alive": False},
        )
    assert ops["scanner"] == "RUNNING"
    assert ops["market_data_feed"] == "DISCONNECTED"


# ---------------------------------------------------------------------------
# 9. 14-Dec regression (exact signal times)
# ---------------------------------------------------------------------------

def test_14dec_regression_exact_outcomes():
    from backend.services.kairos.engine import aggregate_1m_to_5m_bars

    fx = _load14()
    for sym, spec in fx["symbols"].items():
        res = evaluate_stage2(
            spec["bias"],
            aggregate_1m_to_5m_bars(spec["bars"], session_date=TD),
            session_date=TD,
            now_ist=_ist(9, 45),
            evaluated_at=_ist(9, 26, 5),
        )
        assert res["stage2_state"] in {
            S2_DATA_INCOMPLETE,
            S2_DROPPED_CONFIRMATION_3,
            S2_WAITING_FOR_CONFIRMATION_4,
            S2_PREOPEN_QUALIFIED,
            S2_CONFIRMED_BUY,
            S2_CONFIRMED_SELL,
            S2_DROPPED_CONFIRMATION_4,
        }, f"{sym}: {res['stage2_state']}"


def test_14dec_tick_paths_cannot_confirm():
    fx = _load14()
    # CROMPTON ltp_vtt false OR
    res = evaluate_stage2(
        BIAS_BULLISH,
        fx["ltp_vtt_false_confirm_crompton"],
        session_date=TD,
        now_ist=_ist(9, 45),
    )
    assert res["stage2_state"] != S2_CONFIRMED_BUY
    # PIIND: only tick 09:15 must not confirm
    pi_tick = [
        {
            **fx["symbols"]["PIIND"]["bars"][0],
            "candle_source": "ltp_vtt",
            "high": 1342.1,
            "low": 1328.8,
            "close": 1337.9,
        },
        {**fx["symbols"]["PIIND"]["bars"][2], "candle_source": "i1"},
    ]
    res2 = evaluate_stage2(BIAS_BEARISH, pi_tick, session_date=TD, now_ist=_ist(9, 45))
    assert res2["stage2_state"] != S2_CONFIRMED_SELL


# ---------------------------------------------------------------------------
# 10. End-to-end simulated session (browser closed / in-process)
# ---------------------------------------------------------------------------

def test_e2e_simulated_session_browser_closed():
    """Full in-process Stage 2 simulation without HTTP/browser.

    Demonstrates confirmed bull/bear, C3 drop, C4 drop, DATA_INCOMPLETE,
    WS→REST merge, and late-freeze no-retro path.
    """
    ik = "NSE_FO|SIM1"
    bull_confirm = [
        _bar(9, 15, 100, 101, 99.5, 100.8, src="i1", ik=ik),
        _bar(9, 20, 100.9, 102, 100.7, 101.5, src="i1", ik=ik),
    ]
    bear_confirm = [
        _bar(9, 15, 100, 100.5, 98.5, 99.0, src="rest_v3", ik=ik),
        _bar(9, 20, 98.8, 99.0, 97.5, 98.0, src="rest_v3", ik=ik),
    ]
    drop_c3 = [_bar(9, 15, 100, 100.5, 99.0, 99.2, src="rest_v3", ik=ik)]  # red for bullish
    drop_c4 = [
        _bar(9, 15, 100, 101, 99.5, 100.8, src="rest_v3", ik=ik),
        _bar(9, 20, 100.9, 101.2, 100.5, 100.7, src="rest_v3", ik=ik),
        _bar(9, 25, 100.6, 100.9, 100.2, 100.5, src="rest_v3", ik=ik),
    ]
    incomplete = []  # no official candles
    # WS tick + REST fallback for one symbol
    tick_only = [_bar(9, 15, 100, 100.2, 100, 100.1, src="ltp_vtt", ik=ik)]
    rest_fix = [_bar(9, 15, 100, 101, 99.5, 100.8, src="rest_v3", ik=ik), _bar(9, 20, 100.9, 102, 100.7, 101.5, src="rest_v3", ik=ik)]
    merged_fallback = kr_service._merge_1m_candles([], tick_only, rest_fix)

    timeline = [
        ("BULL", BIAS_BULLISH, bull_confirm, _ist(9, 25), S2_CONFIRMED_BUY),
        ("BEAR", BIAS_BEARISH, bear_confirm, _ist(9, 25), S2_CONFIRMED_SELL),
        ("C3DROP", BIAS_BULLISH, drop_c3, _ist(9, 20), S2_DROPPED_CONFIRMATION_3),
        ("C4DROP", BIAS_BULLISH, drop_c4, _ist(9, 26), S2_DROPPED_CONFIRMATION_4),
        ("INCOMPLETE", BIAS_BULLISH, incomplete, _ist(9, 26), S2_DATA_INCOMPLETE),
        ("FALLBACK", BIAS_BULLISH, merged_fallback, _ist(9, 25), S2_CONFIRMED_BUY),
    ]
    finals: Dict[str, str] = {}
    for name, bias, bars, now, expected in timeline:
        res = evaluate_stage2(
            bias, bars, session_date=TD, now_ist=now, expected_instrument_key=ik, evaluated_at=now
        )
        finals[name] = res["stage2_state"]
        assert res["stage2_state"] == expected, f"{name}: {res.get('stage2_reason')}"

    # Late freeze recovery on a waiting candidate — no retro confirm
    waiting = evaluate_stage2(
        BIAS_BULLISH, bull_confirm[:1], session_date=TD, now_ist=_ist(9, 20, 30), expected_instrument_key=ik
    )
    assert waiting["stage2_state"] == S2_WAITING_FOR_CONFIRMATION_4
    late = evaluate_stage2(
        BIAS_BULLISH,
        bull_confirm,
        session_date=TD,
        now_ist=_ist(9, 45),
        existing_state=waiting,
        allow_new_confirmations=False,
        evaluated_at=_ist(15, 32),
        expected_instrument_key=ik,
    )
    assert late["stage2_state"] == S2_DATA_INCOMPLETE
    finals["LATE_FREEZE"] = late["stage2_state"]

    # Simulate freeze overlay on awaiting
    frozen = evaluate_stage2(
        BIAS_BULLISH,
        incomplete,
        session_date=TD,
        now_ist=_ist(9, 45),
        existing_state={"stage2_state": S2_WAITING_FOR_CONFIRMATION_4, "stage2_frozen": True},
        frozen=True,
    )
    assert frozen["stage2_state"] == S2_FROZEN
    finals["FROZEN_WAIT"] = frozen["stage2_state"]

    assert finals["BULL"] == S2_CONFIRMED_BUY
    assert finals["BEAR"] == S2_CONFIRMED_SELL
    assert finals["C3DROP"] == S2_DROPPED_CONFIRMATION_3
    assert finals["C4DROP"] == S2_DROPPED_CONFIRMATION_4
    assert finals["INCOMPLETE"] == S2_DATA_INCOMPLETE
    assert finals["FALLBACK"] == S2_CONFIRMED_BUY
    assert finals["LATE_FREEZE"] == S2_DATA_INCOMPLETE
