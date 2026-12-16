"""Gate 2A evidence: remediation SQL + freeze behaviour against a REAL isolated Postgres.

Not part of the app test suite (evidence for KAIROS_GATE_2A_READINESS_REPORT.md).
Reuses the guarded ``pg`` fixture: refuses any host other than 127.0.0.1/localhost and any
database whose name lacks "staging"/"test".

    KAIROS_STAGING_DATABASE_URL=postgresql://kairos@127.0.0.1:55433/kairos_staging_local \
    DATABASE_URL=$KAIROS_STAGING_DATABASE_URL PYTHONPATH=. \
      python3 -m pytest docs/kairos-reports/2026-12-16/raw/gate2a/test_gate2a_pg_remediation.py -v
"""
from __future__ import annotations

import threading
import time
from contextlib import ExitStack
from datetime import date, datetime, timedelta
from unittest import mock

import pytest
from sqlalchemy import text

from backend.services import upstox_market_feed as umf
from backend.services import ws_candle_writer as wcw
from backend.services.kairos import persistence as pers
from backend.services.kairos import service as svc
from backend.services.kairos.config import PG_LOCK_KAIROS_FREEZE, freeze_lock_key
from backend.services.kairos.csv_processor import parse_preopen_csv
from backend.services.kairos.engine import select_stage2_candidates_from_rows
from backend.test_kairos_advisory_lock_concurrency import _seed_upload  # noqa: F401
from backend.test_kairos_upload_remediation import (  # noqa: F401 - `pg` is a fixture
    CSV_A,
    IST,
    STAGING_URL,
    TD,
    _ist,
    pg,
    requires_staging_pg,
)

pytestmark = requires_staging_pg


def _holders(pg, key: int):
    """Server-side holders of a bigint advisory lock (classid=hi32, objid=lo32, objsubid=1)."""
    return [
        r["pid"]
        for r in pg.q(
            "SELECT pid FROM pg_locks WHERE locktype='advisory' AND granted AND objsubid=1 "
            "AND classid=:hi AND objid=:lo",
            hi=(key >> 32) & 0xFFFFFFFF,
            lo=key & 0xFFFFFFFF,
        )
    ]


def _stock(pg, sym: str):
    return pg.q(
        "SELECT signal_late, detected_at, c4_candle_close_at, detection_lag_ms, tradable, stage2_state "
        "FROM kairos_preopen_stocks WHERE trade_date=:td AND symbol=:s",
        td=TD,
        s=sym,
    )[0]


def _csv_a_qualifying_selection():
    """CSV_A Stage 2 book under the live 10/side cap: never pad, never exceed cap."""
    rows = parse_preopen_csv(CSV_A)
    bulls, bears = select_stage2_candidates_from_rows(rows)
    return bulls, bears


@pytest.fixture
def seeded(pg):
    _seed_upload()
    bulls, bears = _csv_a_qualifying_selection()
    expected = {r["symbol"] for r in bulls + bears}
    qualifying = {
        r["symbol"]
        for r in parse_preopen_csv(CSV_A)
        if r.get("bias") in ("BULLISH", "BEARISH")
    }
    sel = pg.q(
        "SELECT symbol FROM kairos_preopen_stocks WHERE trade_date=:td AND stage2_selected ORDER BY symbol",
        td=TD,
    )
    selected = {r["symbol"] for r in sel}
    # Grounded in actual qualifying candidates: CSV_A has 8 bull + 7 bear, all
    # under the 10/side cap, so the persisted book is the full qualifying set.
    assert expected == qualifying
    assert len(bulls) == 8 and len(bears) == 7
    assert selected == expected
    assert len(sel) == len(expected)
    assert "NEUT1" not in selected
    return pg


# ---------------------------------------------------------------- C4 timing SQL


def test_detection_timing_is_write_once_and_lateness_monotonic(seeded):
    pg = seeded
    t_close = _ist(9, 25)
    t_det_late = _ist(9, 31, 29)  # 389 s after candle close (16-Dec ITC signature)
    pers.update_stock_live_states(TD, [{
        "symbol": "BEAR1", "stage2_state": "CONFIRMED_SELL", "signal_late": True,
        "detected_at": t_det_late, "c4_candle_close_at": t_close, "detection_lag_ms": 389_000, "tradable": False,
    }])
    # A later TERMINAL / FROZEN re-evaluation must not make it look on time.
    pers.update_stock_live_states(TD, [{
        "symbol": "BEAR1", "signal_late": False, "detected_at": _ist(9, 25, 5),
        "c4_candle_close_at": _ist(9, 26), "detection_lag_ms": 5_000, "tradable": True,
    }])
    pers.update_stock_live_states(TD, [{"symbol": "BEAR1", "signal_late": None, "tradable": None}])
    r = _stock(pg, "BEAR1")
    assert r["signal_late"] is True
    assert r["tradable"] is False
    assert r["detection_lag_ms"] == 389_000
    assert r["detected_at"] == t_det_late and r["c4_candle_close_at"] == t_close

    # On-time path: NULL -> True, then None keeps True, False demotes permanently.
    pers.update_stock_live_states(TD, [{"symbol": "BULL1", "stage2_state": "CONFIRMED_BUY", "signal_late": False,
                                        "detection_lag_ms": 3_000, "tradable": True}])
    pers.update_stock_live_states(TD, [{"symbol": "BULL1", "tradable": None}])
    assert _stock(pg, "BULL1")["tradable"] is True
    pers.update_stock_live_states(TD, [{"symbol": "BULL1", "tradable": False}])
    pers.update_stock_live_states(TD, [{"symbol": "BULL1", "tradable": True}])
    assert _stock(pg, "BULL1")["tradable"] is False


def test_events_persist_detection_columns(seeded):
    n = pers.record_stage2_events(TD, "BEAR1", [{
        "prev_state": "WAITING_FOR_CONFIRMATION_4", "new_state": "CONFIRMED_SELL",
        "event_time": _ist(9, 31, 29), "bar_time": _ist(9, 24), "price": 98.0, "reason": "c4",
        "detected_at": _ist(9, 31, 29), "detection_lag_ms": 389_000,
    }])
    assert n == 1
    ev = [e for e in pers.list_stage2_events(TD) if e["symbol"] == "BEAR1"][0]
    assert ev["detection_lag_ms"] == 389_000 and ev["detected_at"] is not None


def test_paper_entry_refused_for_late_signal_from_real_db_row(seeded):
    pers.update_stock_live_states(TD, [{
        "symbol": "BEAR1", "stage2_state": "CONFIRMED_SELL", "signal_late": True,
        "detection_lag_ms": 389_000, "tradable": False,
    }])
    with pytest.raises(ValueError, match="detected late"):
        svc.open_tracked_trade(trade_date=TD, symbol="BEAR1", trade_type="PAPER", now_ist=_ist(9, 32))


# ---------------------------------------------------------------- freeze status SQL


def test_mark_freeze_status_never_touches_frozen_row(seeded):
    pg = seeded
    svc.ensure_stage2_selection(TD)
    assert pers.mark_stage2_freeze_status(TD, "IN_PROGRESS", started_at=_ist(9, 45, 1)) == 1
    s = pers.get_stage2_session(TD)
    assert s["freeze_status"] == "IN_PROGRESS" and s["frozen"] is False
    assert pers.mark_stage2_freeze_status(TD, "FAILED", reason="boom") == 1
    assert pers.get_stage2_session(TD)["freeze_failure_reason"] == "boom"
    frozen = pers.persist_stage2_freeze(
        TD, frozen_at=_ist(9, 45, 30), final_snapshot=[], selected_bullish_count=6, selected_bearish_count=6,
        freeze_trigger="scheduled", freeze_on_time=True, freeze_started_at=_ist(9, 45, 1), final_eval_partial=False,
    )
    assert frozen["freeze_status"] == "FROZEN" and frozen["frozen"] is True
    assert pers.mark_stage2_freeze_status(TD, "FAILED", reason="late") == 0
    again = pers.persist_stage2_freeze(
        TD, frozen_at=_ist(17, 53, 29), final_snapshot=[{"x": 1}], selected_bullish_count=6,
        selected_bearish_count=6, freeze_trigger="watchdog", freeze_on_time=False, missed_freeze=True,
    )
    row = pg.q("SELECT frozen_at, freeze_trigger, freeze_status, freeze_on_time FROM kairos_stage2_sessions "
               "WHERE trade_date=:td", td=TD)[0]
    assert row["frozen_at"] == _ist(9, 45, 30) and row["freeze_trigger"] == "scheduled"
    assert row["freeze_status"] == "FROZEN" and row["freeze_on_time"] is True
    assert again["frozen"] is True


# ---------------------------------------------------------------- per-date lock


def test_per_date_lock_not_blocked_by_legacy_or_other_day_holder(seeded):
    """A stuck holder of legacy 81452002 (the 16-Dec pid 618191 situation) or of another day's
    key must not block today's freeze; today's key is released afterwards."""
    pg = seeded
    other = pg.engine.connect()
    try:
        other.execute(text("SELECT pg_advisory_lock(:k)"), {"k": PG_LOCK_KAIROS_FREEZE})
        other.execute(text("SELECT pg_advisory_lock(:k)"), {"k": freeze_lock_key(TD - timedelta(days=1))})
        other.commit()
        with mock.patch.object(svc, "arm_kairos_ws", return_value={"ok": True}):
            res = svc.freeze_stage2_session(trade_date=TD, now_ist=_ist(10, 0), allow_rest_fallback=False,
                                            freeze_trigger="watchdog")
        assert res["ok"] and res["already_frozen"] is False and res["session"]["frozen"] is True
        assert _holders(pg, freeze_lock_key(TD)) == []
        assert pers.advisory_lock_status(freeze_lock_key(TD)) == {"held": False}
        # The other holder is untouched.
        assert len(_holders(pg, freeze_lock_key(TD - timedelta(days=1)))) == 1
    finally:
        other.close()


def test_freeze_skipped_while_same_day_key_held_by_other_worker(seeded):
    pg = seeded
    other = pg.engine.connect()
    try:
        assert other.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": freeze_lock_key(TD)}).scalar()
        other.commit()
        res = svc.freeze_stage2_session(trade_date=TD, now_ist=_ist(10, 0), allow_rest_fallback=False)
        assert res.get("skipped") is True and res["reason"] == "freeze already running"
        assert not (pers.get_stage2_session(TD) or {}).get("frozen")
    finally:
        other.close()


# ---------------------------------------------------------------- bounded freeze + honest timestamps


def _hanging_eval(hold_event: threading.Event, persisted: list):
    """Persists BULL1 through the real gate, then 'hangs' like a stalled REST call."""
    def fn(td, selected, *, cancel_event=None, persist_gate=None, **kw):
        with persist_gate:
            pers.update_stock_live_states(td, [{"symbol": selected[0]["symbol"], "evaluation_status": "EVAL_OK"}])
            persisted.append(selected[0]["symbol"])
        while not hold_event.is_set() and not (cancel_event is not None and cancel_event.is_set()):
            time.sleep(0.02)
        return {"evaluated": 1, "cancelled": bool(cancel_event and cancel_event.is_set())}
    return fn


def test_bounded_final_eval_times_out_and_records_honest_late_timestamp(seeded):
    """Job claims 09:45:02 (as on 16-Dec) but persists at the real wall clock → recorded late."""
    pg = seeded
    hold, persisted = threading.Event(), []
    wall = datetime.now(IST)
    with ExitStack() as st:
        st.enter_context(mock.patch.object(svc, "_evaluate_and_persist_selected", side_effect=_hanging_eval(hold, persisted)))
        st.enter_context(mock.patch.object(svc, "arm_kairos_ws", return_value={"ok": True}))
        t0 = time.monotonic()
        res = svc.freeze_stage2_session(trade_date=TD, now_ist=_ist(9, 45, 2), allow_rest_fallback=False,
                                        final_eval_budget_sec=0.5)
        dur = time.monotonic() - t0
    hold.set()
    assert dur < 6.0, dur
    assert res["final_eval"]["timed_out"] is True and res["final_eval"]["partial"] is True
    s = pg.q("SELECT frozen, frozen_at, freeze_started_at, freeze_on_time, missed_freeze, freeze_status, "
             "final_eval_partial, freeze_reason FROM kairos_stage2_sessions WHERE trade_date=:td", td=TD)[0]
    assert s["frozen"] is True and s["freeze_status"] == "FROZEN" and s["final_eval_partial"] is True
    if wall > _ist(9, 46, 30):  # real clock is past grace → must be recorded late, never "09:45 on time"
        assert s["freeze_on_time"] is False and s["missed_freeze"] is True
        assert s["frozen_at"] >= wall - timedelta(seconds=1)
        assert "MISSED 09:45 FREEZE" in s["freeze_reason"]
    assert s["freeze_started_at"] is not None and s["frozen_at"] >= s["freeze_started_at"]
    assert len(persisted) == 1  # the in-budget evaluation write landed before the snapshot
    assert _holders(pg, freeze_lock_key(TD)) == []


def test_on_time_freeze_when_persist_clock_within_grace(seeded):
    pg = seeded
    hold, persisted = threading.Event(), []
    hold.set()
    with ExitStack() as st:
        st.enter_context(mock.patch.object(svc, "_now_ist", return_value=_ist(9, 45, 5)))
        st.enter_context(mock.patch.object(svc, "_evaluate_and_persist_selected", side_effect=_hanging_eval(hold, persisted)))
        st.enter_context(mock.patch.object(svc, "arm_kairos_ws", return_value={"ok": True}))
        res = svc.freeze_stage2_session(trade_date=TD, allow_rest_fallback=False, final_eval_budget_sec=5)
    s = res["session"]
    assert s["freeze_on_time"] is True and s["missed_freeze"] is False
    assert res["final_eval"]["timed_out"] is False
    assert _holders(pg, freeze_lock_key(TD)) == []


def test_lock_released_and_status_failed_on_exception(seeded):
    pg = seeded
    with mock.patch.object(svc, "_persist_freeze_from_db", side_effect=RuntimeError("db down")):
        with pytest.raises(RuntimeError):
            svc.freeze_stage2_session(trade_date=TD, now_ist=_ist(10, 0), allow_rest_fallback=False)
    s = pers.get_stage2_session(TD)
    assert s["frozen"] is False and s["freeze_status"] == "FAILED" and "db down" in s["freeze_failure_reason"]
    assert _holders(pg, freeze_lock_key(TD)) == []


def test_watchdog_cancels_stuck_run_and_freezes_from_db(seeded):
    pg = seeded
    hold, persisted = threading.Event(), []
    out = {}

    def stuck_eval(td, selected, *, cancel_event=None, persist_gate=None, **kw):
        hold.wait(30)  # hung REST call: ignores cancel until it returns
        return {"evaluated": 0, "cancelled": bool(cancel_event and cancel_event.is_set())}

    with ExitStack() as st:
        st.enter_context(mock.patch.object(svc, "_evaluate_and_persist_selected", side_effect=stuck_eval))
        st.enter_context(mock.patch.object(svc, "arm_kairos_ws", return_value={"ok": True}))
        st.enter_context(mock.patch.object(svc, "FREEZE_STUCK_SEC", 1.0))
        th = threading.Thread(target=lambda: out.setdefault("a", svc.freeze_stage2_session(
            trade_date=TD, now_ist=_ist(9, 45, 2), allow_rest_fallback=False, final_eval_budget_sec=60)))
        th.start()
        time.sleep(0.4)
        assert svc.freeze_watchdog_tick(now_ist=_ist(9, 45, 30))["action"] == "wait_live"
        assert len(_holders(pg, freeze_lock_key(TD))) == 1
        time.sleep(1.0)
        wd = svc.freeze_watchdog_tick(now_ist=_ist(9, 47))
        assert wd["action"] == "fallback_freeze", wd
        s = pers.get_stage2_session(TD)
        assert s["frozen"] is True and s["freeze_trigger"] == "watchdog_fallback" and s["final_eval_partial"] is True
        hold.set()
        th.join(10)
    assert not th.is_alive()
    assert out["a"]["ok"] is True
    assert pers.get_stage2_session(TD)["freeze_trigger"] == "watchdog_fallback"  # first persist wins
    assert _holders(pg, freeze_lock_key(TD)) == []


def test_page_view_never_freezes_past_or_after_close_session(seeded):
    sess = {"frozen": False}
    assert svc._lazy_live_freeze_allowed(TD, _ist(20, 30), sess, True) is False  # after close, same day
    assert svc._lazy_live_freeze_allowed(TD, _ist(10, 0, d=date(2026, 12, 17)), sess, True) is False  # past date
    assert svc._lazy_live_freeze_allowed(TD, _ist(10, 0), sess, True) is True


# ---------------------------------------------------------------- batched writer on real PG

_WS_DDL = [
    """CREATE TABLE IF NOT EXISTS upstox_ws_intraday_1m (
        instrument_key TEXT NOT NULL, candle_time TIMESTAMPTZ NOT NULL,
        open DOUBLE PRECISION NOT NULL, high DOUBLE PRECISION NOT NULL,
        low DOUBLE PRECISION NOT NULL, close DOUBLE PRECISION NOT NULL,
        oi_open BIGINT, oi_high BIGINT, oi_low BIGINT, oi_close BIGINT, volume BIGINT,
        bid_depth_qty BIGINT, ask_depth_qty BIGINT, tbq BIGINT, tsq BIGINT, candle_source TEXT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT pk_upstox_ws_intraday_1m PRIMARY KEY (instrument_key, candle_time))""",
    """CREATE TABLE IF NOT EXISTS upstox_ws_orderflow_1m (
        instrument_key TEXT NOT NULL, bucket_time TIMESTAMPTZ NOT NULL, oi BIGINT, oi_change INTEGER DEFAULT 0,
        bid_depth_qty BIGINT DEFAULT 0, ask_depth_qty BIGINT DEFAULT 0, depth_imbalance_ratio DOUBLE PRECISION,
        tbq BIGINT DEFAULT 0, tsq BIGINT DEFAULT 0, pressure_ratio DOUBLE PRECISION, ltp DOUBLE PRECISION,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT pk_upstox_ws_orderflow_1m PRIMARY KEY (instrument_key, bucket_time))""",
    """CREATE TABLE IF NOT EXISTS upstox_ws_orderflow_latest (
        instrument_key TEXT PRIMARY KEY, bid_depth_qty BIGINT DEFAULT 0, ask_depth_qty BIGINT DEFAULT 0,
        depth_imbalance_ratio DOUBLE PRECISION, tbq BIGINT DEFAULT 0, tsq BIGINT DEFAULT 0,
        pressure_ratio DOUBLE PRECISION, oi BIGINT, ltp DOUBLE PRECISION, oi_change INTEGER DEFAULT 0,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""",
]


@pytest.fixture
def ws_tables(pg):
    for ddl in _WS_DDL:
        pg.q(ddl)
    pg.q("TRUNCATE upstox_ws_intraday_1m, upstox_ws_orderflow_1m, upstox_ws_orderflow_latest")
    return pg


def _bar(i: int, close: float, oi: int | None = None):
    return {"open": 100.0 + i, "high": max(100.0 + i, close), "low": min(100.0 + i, close), "close": close,
            "oi_open": oi, "oi_close": oi, "oi_high": oi, "oi_low": oi, "volume": None, "candle_source": "ltp_tick"}


def test_writer_batches_dedupes_and_commits_once_per_batch_on_real_pg(ws_tables):
    pg = ws_tables
    w = wcw.WsCandleWriter(session_factory=pg.SL, batch_write_fn=umf._batch_write, flush_interval_sec=3600, max_batch=500)
    minute = _ist(9, 18).isoformat()
    for version in range(3):
        for i in range(180):
            p = umf._ws_1m_params(f"NSE_FO|{i}", minute, _bar(i, 100.0 + i + version, oi=1000 + i))
            w.submit("ws_1m", (f"NSE_FO|{i}", minute), p)
    assert w.flush_now() == 180  # coalesced to the latest version per key
    c = w.metrics()["counters"]
    assert c["commits"] == 1 and c["batches"] == 1 and c["coalesced"] == 360
    rows = pg.q("SELECT count(*) AS n, min(close) AS lo, max(close) AS hi FROM upstox_ws_intraday_1m")[0]
    assert rows["n"] == 180 and rows["lo"] == 102.0 and rows["hi"] == 281.0
    # Unchanged resubmits (the 16-Dec storm signature) never reach SQL.
    for i in range(180):
        p = umf._ws_1m_params(f"NSE_FO|{i}", minute, _bar(i, 100.0 + i + 2, oi=1000 + i))
        assert w.submit("ws_1m", (f"NSE_FO|{i}", minute), p) is False
    assert w.flush_now() == 0 and w.metrics()["counters"]["commits"] == 1


def test_writer_failure_rolls_back_requeues_and_recovers_on_real_pg(ws_tables):
    pg = ws_tables
    w = wcw.WsCandleWriter(session_factory=pg.SL, batch_write_fn=umf._batch_write, flush_interval_sec=3600)
    pg.q("ALTER TABLE upstox_ws_intraday_1m RENAME TO upstox_ws_intraday_1m_x")
    try:
        p = umf._ws_1m_params("NSE_FO|1", _ist(9, 18).isoformat(), _bar(1, 101.0))
        w.submit("ws_1m", ("NSE_FO|1", _ist(9, 18).isoformat()), p)
        assert w.flush_now(max_batches=1) == 0
        m = w.metrics()
        assert m["counters"]["write_errors"] == 1 and m["pending"] == 1 and "write_errors" in m["active_alerts"]
    finally:
        pg.q("ALTER TABLE upstox_ws_intraday_1m_x RENAME TO upstox_ws_intraday_1m")
    assert w.flush_now() == 1
    assert pg.q("SELECT count(*) AS n FROM upstox_ws_intraday_1m")[0]["n"] == 1
