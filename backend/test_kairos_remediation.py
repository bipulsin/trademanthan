"""Remediation tests for KAIROS Stage 2 reliability (14-Dec-2026 forensic fixes).

Covers official-candle gating, late-freeze no-retro confirms, scheduler health surface,
and 14-Dec REST regression for CROMPTON / BHARTIARTL / PIIND / MCX / SWIGGY.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List
from unittest import mock

import pytz

from backend.services.kairos.config import (
    BIAS_BEARISH,
    BIAS_BULLISH,
    S2_CONFIRMED_BUY,
    S2_CONFIRMED_SELL,
    S2_DATA_INCOMPLETE,
    S2_DROPPED_CONFIRMATION_3,
    S2_DROPPED_CONFIRMATION_4,
    S2_PREOPEN_QUALIFIED,
    S2_WAITING_FOR_CONFIRMATION_4,
)
from backend.services.kairos.engine import (
    evaluate_stage2,
    is_official_complete_candle,
)
from backend.services.kairos import scheduler as kr_sched
from backend.services.kairos import service as kr_service

IST = pytz.timezone("Asia/Kolkata")
FIXTURE_14 = Path(__file__).parent / "tests" / "fixtures" / "kairos_2026_12_14_rest.json"
TD = date(2026, 12, 14)


def _ist(hh: int, mm: int, ss: int = 0) -> datetime:
    return IST.localize(datetime(2026, 12, 14, hh, mm, ss))


def _load_fixture() -> Dict[str, Any]:
    return json.loads(FIXTURE_14.read_text())


def test_ltp_vtt_is_never_official():
    assert not is_official_complete_candle({"candle_source": "ltp_vtt", "open": 1, "high": 2, "low": 1, "close": 2})
    assert is_official_complete_candle({"candle_source": "i1", "open": 1, "high": 2, "low": 1, "close": 2})
    assert is_official_complete_candle({"candle_source": "rest_v3", "open": 1, "high": 2, "low": 1, "close": 2})
    # Production fail-closed: untagged / unknown never official.
    assert not is_official_complete_candle({"open": 1, "high": 2, "low": 1, "close": 2})
    assert not is_official_complete_candle({"candle_source": "mystery_feed", "candle_complete": True})
    # Explicit fixture opt-in only.
    assert is_official_complete_candle(
        {"open": 1, "high": 2, "low": 1, "close": 2}, allow_untagged_fixture=True
    )


def test_ltp_vtt_cannot_pass_c3_or_c4():
    """Tick-sampled opening bar must not produce CONFIRMED (forensic CROMPTON false confirm)."""
    fx = _load_fixture()
    bars = fx["ltp_vtt_false_confirm_crompton"]
    res = evaluate_stage2(
        BIAS_BULLISH,
        bars,
        session_date=TD,
        now_ist=_ist(9, 45),
    )
    assert res["stage2_state"] != S2_CONFIRMED_BUY
    # Official 09:15 missing → DATA_INCOMPLETE after C4 window (09:17 i1 alone cannot invent OR).
    assert res["stage2_state"] in (S2_DATA_INCOMPLETE, S2_DROPPED_CONFIRMATION_4, "PREOPEN_QUALIFIED")
    assert res["stage2_state"] != S2_CONFIRMED_BUY


def test_missing_first_5m_blocks_confirmation_after_deadline():
    bars = [
        {
            "timestamp": "2026-12-14T09:16:00+05:30",
            "open": 100,
            "high": 101,
            "low": 99,
            "close": 100.5,
            "volume": 1000,
            "candle_source": "rest_v3",
        }
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 26))
    assert res["stage2_state"] == S2_DATA_INCOMPLETE


def test_second_5m_close_equal_or_above_first_high_passes():
    bars = [
        {"timestamp": "2026-12-14T09:15:00+05:30", "open": 100, "high": 101, "low": 99.5, "close": 100.8, "volume": 5000, "candle_source": "rest_v3"},
        {"timestamp": "2026-12-14T09:20:00+05:30", "open": 100.8, "high": 102.5, "low": 100.6, "close": 101.0, "volume": 3500, "candle_source": "rest_v3"},
    ]
    mid = evaluate_stage2(BIAS_BULLISH, bars[:1], session_date=TD, now_ist=_ist(9, 20))
    assert mid["stage2_state"] == S2_WAITING_FOR_CONFIRMATION_4
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 25))
    assert res["stage2_state"] == S2_CONFIRMED_BUY
    assert res["signal_at"].strftime("%H:%M") == "09:25"


def test_second_5m_close_below_first_high_drops_c4():
    bars = [
        {"timestamp": "2026-12-14T09:15:00+05:30", "open": 100, "high": 101, "low": 99.5, "close": 100.8, "volume": 5000, "candle_source": "rest_v3"},
        {"timestamp": "2026-12-14T09:20:00+05:30", "open": 100.6, "high": 100.9, "low": 100.2, "close": 100.5, "volume": 2800, "candle_source": "rest_v3"},
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 25))
    assert res["stage2_state"] == S2_DROPPED_CONFIRMATION_4


def test_later_5m_candle_cannot_confirm():
    bars = [
        {"timestamp": "2026-12-14T09:15:00+05:30", "open": 100, "high": 101, "low": 99.5, "close": 100.8, "volume": 5000, "candle_source": "rest_v3"},
        {"timestamp": "2026-12-14T09:20:00+05:30", "open": 100.9, "high": 101.2, "low": 100.5, "close": 100.7, "volume": 3000, "candle_source": "rest_v3"},
        {"timestamp": "2026-12-14T09:25:00+05:30", "open": 100.5, "high": 103.0, "low": 100.4, "close": 102.5, "volume": 4000, "candle_source": "rest_v3"},
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 26))
    assert res["stage2_state"] == S2_DROPPED_CONFIRMATION_4


def test_late_freeze_blocks_retrospective_confirmations():
    bars = [
        {"timestamp": "2026-12-14T09:15:00+05:30", "open": 100, "high": 101, "low": 99.5, "close": 100.8, "volume": 5000, "candle_source": "rest_v3"},
        {"timestamp": "2026-12-14T09:20:00+05:30", "open": 100.9, "high": 102.0, "low": 100.7, "close": 101.5, "volume": 4000, "candle_source": "rest_v3"},
    ]
    res = evaluate_stage2(
        BIAS_BULLISH,
        bars,
        session_date=TD,
        now_ist=_ist(9, 45),
        allow_new_confirmations=False,
        existing_state={"stage2_state": "WAITING_FOR_CONFIRMATION_4"},
        evaluated_at=_ist(15, 32),
    )
    assert res["stage2_state"] == S2_DATA_INCOMPLETE
    assert res["signal_at"] is None
    assert "retrospective" in (res.get("stage2_reason") or "").lower() or "LATE" in (res.get("evaluation_status") or "")


def test_utc_ist_official_0915_detection():
    """WS bars stored as UTC 03:45 == IST 09:15 must be detected as official when tagged i1."""
    bars = [
        {
            "timestamp": datetime(2026, 12, 14, 3, 45, tzinfo=__import__("datetime").timezone.utc),
            "open": 100,
            "high": 101,
            "low": 99,
            "close": 100.5,
            "volume": 1000,
            "candle_source": "i1",
        }
    ]
    assert kr_service._has_official_0915(bars, TD)


def test_replay_2026_12_14_focus_symbols():
    fx = _load_fixture()
    from backend.services.kairos.engine import aggregate_1m_to_5m_bars

    for sym, spec in fx["symbols"].items():
        res = evaluate_stage2(
            spec["bias"],
            aggregate_1m_to_5m_bars(spec["bars"], session_date=TD),
            session_date=TD,
            now_ist=_ist(9, 45),
            evaluated_at=_ist(9, 26, 5),
        )
        # 14-Dec fixture stops at 09:18, so a complete second 5m candle is unavailable.
        assert res["stage2_state"] in {
            S2_DATA_INCOMPLETE,
            S2_DROPPED_CONFIRMATION_3,
            S2_WAITING_FOR_CONFIRMATION_4,
            S2_PREOPEN_QUALIFIED,
        }, f"{sym}: got {res['stage2_state']} reason={res.get('stage2_reason')}"


def test_swiggy_ltp_vtt_green_cannot_override_official_red():
    """Incomplete WS green OR + official REST red → C3 fail on official path."""
    fx = _load_fixture()
    rest = fx["symbols"]["SWIGGY"]["bars"]
    tick = [
        {
            "timestamp": "2026-12-14T09:15:00+05:30",
            "open": 220.1,
            "high": 221.29,
            "low": 220.1,
            "close": 220.54,
            "volume": 178850,
            "candle_source": "ltp_vtt",
        }
    ]
    merged = kr_service._merge_1m_candles([], tick, rest)
    from backend.services.kairos.engine import aggregate_1m_to_5m_bars

    res = evaluate_stage2(
        BIAS_BULLISH,
        aggregate_1m_to_5m_bars(merged, session_date=TD),
        session_date=TD,
        now_ist=_ist(9, 20),
    )
    assert res["stage2_state"] == S2_DROPPED_CONFIRMATION_3


def test_scheduler_health_reports_start_failure():
    prev = dict(kr_sched._scheduler_meta)
    try:
        kr_sched._scheduler_meta["scheduler_running"] = False
        kr_sched._scheduler_meta["start_error"] = "boom"
        h = kr_sched.get_scheduler_health()
        assert h["scheduler_running"] is False
        assert h["start_error"] == "boom"
        ops = kr_service.build_ops_status(trade_date=TD, session={"frozen": False}, ws_diag={})
        assert ops["scanner"] == "ERROR"
    finally:
        kr_sched._scheduler_meta.clear()
        kr_sched._scheduler_meta.update(prev)


def test_scheduler_start_sets_running_flag():
    """start_kairos_scheduler must set running meta (stop afterward to avoid leaking jobs)."""
    # If already running in this process, skip start.
    if kr_sched._scheduler is not None and getattr(kr_sched._scheduler, "running", False):
        h = kr_sched.get_scheduler_health()
        assert h["scheduler_running"] is True
        return
    try:
        with mock.patch("backend.services.kairos.persistence.ensure_tables"):
            with mock.patch("backend.services.kairos.service.sync_active_trades_cache", return_value=0):
                kr_sched.start_kairos_scheduler()
        h = kr_sched.get_scheduler_health()
        assert h["scheduler_running"] is True
        assert h["start_error"] is None
        assert "kairos_1m_cycle" in h["jobs"]
        assert "kairos_stage2_freeze_0945" in h["jobs"]
        assert "kairos_freeze_watchdog" in h["jobs"]
    finally:
        kr_sched.stop_kairos_scheduler()


def test_get_live_payload_watchdog_uses_late_freeze_trigger():
    """Past 09:45 unfrozen session → freeze_trigger watchdog_live, no REST retro confirms."""
    calls: List[Dict[str, Any]] = []

    def _fake_freeze(**kwargs):
        calls.append(kwargs)
        return {
            "ok": True,
            "already_frozen": False,
            "session": {
                "frozen": True,
                "frozen_at": _ist(11, 0).isoformat(),
                "freeze_on_time": False,
                "missed_freeze": True,
                "freeze_trigger": kwargs.get("freeze_trigger"),
            },
        }

    with mock.patch.object(kr_service, "_now_ist", return_value=_ist(11, 0)):
        with mock.patch.object(kr_service, "_today_ist", return_value=TD):
            with mock.patch.object(kr_service, "ensure_tables"):
                with mock.patch.object(kr_service, "get_latest_upload", return_value=None):
                    with mock.patch.object(kr_service, "list_stocks_for_date", return_value=[]):
                        with mock.patch.object(
                            kr_service,
                            "ensure_stage2_selection",
                            return_value=([{"symbol": "X", "bias": BIAS_BULLISH}], {"frozen": False}),
                        ):
                            with mock.patch.object(kr_service, "get_latest_trade_date", return_value=TD):
                                with mock.patch.object(kr_service, "freeze_stage2_session", side_effect=_fake_freeze):
                                    with mock.patch(
                                        "backend.services.upstox_market_feed.feed_status",
                                        return_value={"thread_alive": False},
                                    ):
                                        with mock.patch(
                                            "backend.services.upstox_market_feed.get_ws_live_snapshot",
                                            return_value=None,
                                        ):
                                            with mock.patch.object(kr_service, "list_stage2_events", return_value=[]):
                                                with mock.patch.object(kr_service, "list_kairos_trades", return_value=[]):
                                                    with mock.patch.object(
                                                        kr_service, "sector_badges_for_symbols", return_value={}
                                                    ):
                                                        payload = kr_service.get_live_payload(trade_date=TD)
    assert calls, "freeze_stage2_session should be invoked by watchdog"
    assert calls[0].get("freeze_trigger") == "watchdog_live"
    assert calls[0].get("allow_rest_fallback") is False
    assert payload["stage2_session"]["frozen"] is True
    assert payload["ops"]["scanner"] in ("RUNNING", "STOPPED", "ERROR")


def test_polling_does_not_call_run_1m_cycle():
    """GET live path must not evaluate Stage 2 when already frozen / before cutoff without freeze."""
    with mock.patch.object(kr_service, "run_1m_cycle") as cycle:
        with mock.patch.object(kr_service, "_now_ist", return_value=_ist(9, 20)):
            with mock.patch.object(kr_service, "_today_ist", return_value=TD):
                with mock.patch.object(kr_service, "ensure_tables"):
                    with mock.patch.object(kr_service, "get_latest_upload", return_value=None):
                        with mock.patch.object(kr_service, "list_stocks_for_date", return_value=[]):
                            with mock.patch.object(
                                kr_service,
                                "ensure_stage2_selection",
                                return_value=([], {"frozen": False}),
                            ):
                                with mock.patch.object(kr_service, "get_latest_trade_date", return_value=TD):
                                    with mock.patch(
                                        "backend.services.upstox_market_feed.feed_status",
                                        return_value={},
                                    ):
                                        with mock.patch(
                                            "backend.services.upstox_market_feed.get_ws_live_snapshot",
                                            return_value=None,
                                        ):
                                            with mock.patch.object(kr_service, "list_stage2_events", return_value=[]):
                                                with mock.patch.object(kr_service, "list_kairos_trades", return_value=[]):
                                                    kr_service.get_live_payload(trade_date=TD)
        cycle.assert_not_called()


def test_evaluated_at_separated_from_signal_at():
    bars = [
        {"timestamp": "2026-12-14T09:15:00+05:30", "open": 100, "high": 101, "low": 99.5, "close": 100.8, "volume": 5000, "candle_source": "rest_v3"},
        {"timestamp": "2026-12-14T09:20:00+05:30", "open": 100.9, "high": 102.0, "low": 100.7, "close": 101.5, "volume": 4000, "candle_source": "rest_v3"},
    ]
    eval_at = _ist(9, 25, 3)
    res = evaluate_stage2(
        BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 25), evaluated_at=eval_at
    )
    assert res["stage2_state"] == S2_CONFIRMED_BUY
    assert res["signal_at"].strftime("%H:%M:%S") == "09:25:00"
    assert res["evaluated_at"] == eval_at


def test_observation_mode_does_not_alter_c1_c4_results(monkeypatch):
    """KAIROS_OBSERVATION_ONLY must not change evaluate_stage2 outcomes."""
    bars = [
        {
            "timestamp": "2026-12-14T09:15:00+05:30",
            "open": 100,
            "high": 101,
            "low": 99.5,
            "close": 100.8,
            "volume": 5000,
            "candle_source": "rest_v3",
            "candle_complete": True,
        },
        {
            "timestamp": "2026-12-14T09:20:00+05:30",
            "open": 100.9,
            "high": 102.0,
            "low": 100.7,
            "close": 101.5,
            "volume": 4000,
            "candle_source": "rest_v3",
            "candle_complete": True,
        },
    ]
    monkeypatch.setenv("KAIROS_OBSERVATION_ONLY", "true")
    from backend.services.kairos import config as kr_cfg

    assert kr_cfg.kairos_observation_only() is True
    assert kr_cfg.kairos_auto_broker_orders_enabled() is False
    a = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 25))
    monkeypatch.setenv("KAIROS_OBSERVATION_ONLY", "false")
    monkeypatch.setenv("KAIROS_AUTO_BROKER_ORDERS", "false")
    b = evaluate_stage2(BIAS_BULLISH, bars, session_date=TD, now_ist=_ist(9, 25))
    assert a["stage2_state"] == b["stage2_state"] == S2_CONFIRMED_BUY
    assert a.get("signal_at") == b.get("signal_at")


def test_ops_status_exposes_version_and_observation_mode(monkeypatch):
    monkeypatch.setenv("KAIROS_OBSERVATION_ONLY", "true")
    monkeypatch.setenv("GIT_SHA", "abcdef1234567890")
    # Avoid DB: session=None still calls get_stage2_session when not passed carefully —
    # pass an empty session dict and stub scheduler only.
    with mock.patch.object(kr_sched, "get_scheduler_health", return_value={"scheduler_running": True}):
        with mock.patch.object(kr_service, "get_stage2_session", return_value=None):
            ops = kr_service.build_ops_status(
                trade_date=TD,
                session={"frozen": False},
                ws_diag={"thread_alive": True},
            )
    assert ops["observation_only"] is True
    assert ops["execution_mode"] == "OBSERVATION"
    assert ops["auto_broker_orders"] is False
    assert ops["app_commit"]
    assert ops["strategy_version"]
    assert ops["scanner"] == "RUNNING"
    assert "market_data_feed" in ops
