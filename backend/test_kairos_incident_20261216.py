"""2026-12-16 incident regressions (no DB, no network).

Root cause: after the 09:18:31 feed restart, PARTIAL 1m bars were never CLOSED, so every
flush / tick re-emitted them as synchronous upserts (write storm). Follow-on effects: the
09:45 freeze hung for hours holding a global lock, late C4 detections looked on time, and
the exit monitor depended on the freeze/cycle path.
"""
from __future__ import annotations

import asyncio
import threading
import time
from contextlib import ExitStack
from datetime import date, datetime, timedelta
from typing import Any, Dict, List
from unittest import mock

import pytz

from backend.services import upstox_market_feed as umf
from backend.services import ws_candle_writer as wcw
from backend.services.kairos import persistence as kpers
from backend.services.kairos import scheduler as ksched
from backend.services.kairos import service as svc
from backend.services.kairos.config import (
    BIAS_BEARISH,
    S2_CONFIRMED_SELL,
    freeze_lock_key,
)
from backend.services.kairos.engine import evaluate_stage2
from backend.services.open_low_high import candle_builder as cb
from backend.services.open_low_high.candle_builder import (
    STATE_CLOSED,
    STATE_PARTIAL,
    Candle1m,
    MinuteCandleBuilder,
    TickEvent,
)

IST = pytz.timezone("Asia/Kolkata")
TD = date(2026, 12, 16)


def _ist(h: int, m: int, s: int = 0, us: int = 0, d: date = TD) -> datetime:
    return IST.localize(datetime(d.year, d.month, d.day, h, m, s, us))


def _tick(ik: str, ts: datetime, ltp: float) -> TickEvent:
    return TickEvent(instrument_key=ik, ltp=ltp, exchange_ts=ts)


# ---------------------------------------------------------------------------
# Candle builder lifecycle
# ---------------------------------------------------------------------------

def test_partial_bar_emitted_at_most_once():
    clock = {"now": _ist(9, 18, 20)}
    closed: List[Candle1m] = []
    b = MinuteCandleBuilder(on_closed=closed.append, now_fn=lambda: clock["now"])
    ik = "NSE_FO|1"
    b.ingest_tick(_tick(ik, _ist(9, 18, 5), 100.0))
    b.ingest_tick(_tick(ik, _ist(9, 18, 15), 100.5))
    clock["now"] = _ist(9, 18, 31)
    touched = b.mark_partial_on_reconnect([ik])
    assert len(touched) == 1 and touched[0].state == STATE_PARTIAL
    b.ingest_tick(_tick(ik, _ist(9, 18, 40), 101.0))

    clock["now"] = _ist(9, 19, 1)
    for _ in range(3):
        b.flush_closed()
    for s in (2, 3, 4):
        b.ingest_tick(_tick(ik, _ist(9, 19, s), 101.0 + s / 10))

    bars_0918 = [c for c in closed if c.minute_start == _ist(9, 18)]
    assert len(bars_0918) == 1
    assert bars_0918[0].state == STATE_CLOSED and bars_0918[0].partial is True
    assert bars_0918[0].close == 101.0


def test_flush_closed_idempotent_for_closed_and_partial():
    clock = {"now": _ist(9, 18, 20)}
    closed: List[Candle1m] = []
    b = MinuteCandleBuilder(on_closed=closed.append, now_fn=lambda: clock["now"])
    b.ingest_tick(_tick("A", _ist(9, 18, 5), 10.0))
    b.ingest_tick(_tick("B", _ist(9, 18, 6), 20.0))
    b.mark_partial_on_reconnect(["A"])
    clock["now"] = _ist(9, 19, 0, 1)
    assert len(b.flush_closed()) == 2
    for _ in range(5):
        assert b.flush_closed() == []
    assert len(closed) == 2
    st = b.stats()
    assert st["open_bars"] == 0 and st["partial_open"] == 0
    assert st["emits_total"] == 2 and st["closed_partial_total"] == 1


def test_late_tick_after_grace_is_ignored_and_never_reemits():
    clock = {"now": _ist(9, 18, 50)}
    closed: List[Candle1m] = []
    b = MinuteCandleBuilder(on_closed=closed.append, now_fn=lambda: clock["now"])
    b.ingest_tick(_tick("A", _ist(9, 18, 5), 10.0))
    clock["now"] = _ist(9, 19, 30)
    b.flush_closed()
    for i in range(100):
        b.ingest_tick(_tick("A", _ist(9, 18, 59), 11.0 + i))
    assert len(closed) == 1
    assert b.stats()["late_ticks_ignored"] == 100


def _install_feed_harness(clock: Dict[str, datetime]):
    """Fresh global builder on a fake clock + fake writer capturing batch rows (no DB)."""
    written: List[Dict[str, Any]] = []
    commits = {"n": 0}

    class _S:
        def commit(self):
            commits["n"] += 1

        def rollback(self):
            pass

        def close(self):
            pass

    def _batch(db, kind, rows):
        written.extend({"kind": kind, **r} for r in rows)

    w = wcw.WsCandleWriter(session_factory=_S, batch_write_fn=_batch, flush_interval_sec=3600, max_batch=100000)
    w._feed_hooks_installed = True  # no periodic hooks in tests
    b = MinuteCandleBuilder(on_closed=umf._on_closed_1m_persist, now_fn=lambda: clock["now"])
    stack = ExitStack()
    stack.enter_context(mock.patch.object(cb, "_GLOBAL_BUILDER", b))
    prev_writer = wcw.install_writer(w)
    stack.callback(wcw.install_writer, prev_writer)
    stack.callback(w.stop)
    stack.enter_context(mock.patch.object(umf, "_WS_1M_STATE", {}))
    stack.enter_context(mock.patch.object(umf, "_WS_1M_KEYS_BY_IK", {}))
    stack.enter_context(mock.patch.object(umf, "_WS_1M_LAST_FLUSH", {}))
    stack.enter_context(
        mock.patch.object(umf, "_persist_ws_1m_candle", side_effect=AssertionError("sync per-bar DB write"))
    )
    return stack, b, w, written, commits


def test_reconnect_with_180_partial_bars_does_not_cause_upsert_storm():
    """300 instruments, reconnect at 09:18:31 marks 180 PARTIAL, then 1,000 frames (5 minutes)."""
    clock = {"now": _ist(9, 18, 0)}
    stack, b, w, written, commits = _install_feed_harness(clock)
    with stack:
        iks = [f"NSE_FO|{i}" for i in range(300)]
        mono = 1000.0
        for i, ik in enumerate(iks):
            clock["now"] = _ist(9, 18, 5 + i % 25)
            umf._update_ws_1m_candle(ik, 100.0 + i, None, mono, exchange_ts=clock["now"])
        clock["now"] = _ist(9, 18, 31)
        touched = b.mark_partial_on_reconnect(iks[:180])
        assert len(touched) == 180

        start = _ist(9, 18, 31)
        frame_rows: List[int] = []
        for f in range(1000):
            clock["now"] = start + timedelta(seconds=0.3 * f)
            mono = 1000.0 + 31 + 0.3 * f
            for j in range(60):
                ik = iks[(f * 60 + j) % 300]
                umf._update_ws_1m_candle(ik, 100.0 + (f % 7), None, mono, exchange_ts=clock["now"])
            b.flush_closed()  # once per frame, as the feed does
            before = w.metrics()["counters"]["rows_written"]
            w.flush_now()
            frame_rows.append(w.metrics()["counters"]["rows_written"] - before)

        st = b.stats()
        closed_bars = st["closed_total"]
        assert st["closed_partial_total"] == 180  # every PARTIAL bar closed exactly once
        assert st["emits_total"] == closed_bars  # one emit per closed bar
        assert st["duplicate_emit_blocked"] == 0

        ws_rows = [r for r in written if r["kind"] == "ws_1m"]
        distinct = {(r["ik"], r["candle_time"]) for r in ws_rows}
        # Open-bar rows are debounced (2s) + changed-only; bounded by bars × updates/min, never per frame.
        assert len(ws_rows) <= len(distinct) * (1 + 60 / umf._flush_debounce_sec())
        # Steady state: writes per frame do not grow over time.
        first, last = sum(frame_rows[:200]), sum(frame_rows[-200:])
        assert last <= first * 1.5 + 50

        # Quiet market after the last frame: repeated flushes and duplicate ticks write nothing.
        clock["now"] = start + timedelta(minutes=10)
        b.flush_closed()
        w.flush_now()
        settled = w.metrics()["counters"]["rows_written"]
        for _ in range(500):
            b.flush_closed()
        w.flush_now()
        assert w.metrics()["counters"]["rows_written"] == settled
        assert b.stats()["partial_open"] == 0 and b.stats()["open_bars"] == 0
        assert commits["n"] <= 1000 + 2  # ≤ 1 commit per drain, never per row


def test_live_reader_never_closes_or_emits():
    clock = {"now": _ist(9, 18, 10)}
    stack, b, w, written, _ = _install_feed_harness(clock)
    with stack:
        umf._update_ws_1m_candle("NSE_FO|9", 50.0, None, 1.0, exchange_ts=_ist(9, 18, 5))
        clock["now"] = _ist(9, 19, 30)
        rows = umf.get_ws_1m_candles_in_memory("NSE_FO|9", TD)
        assert rows and rows[0].get("state", STATE_CLOSED) == STATE_CLOSED
        assert b.stats()["emits_total"] == 0  # reader did not close/emit
        assert b.stats()["open_bars"] == 1


def _frame(ik: str, ltp: float, ts: datetime) -> Dict[str, Any]:
    ms = int(ts.timestamp() * 1000)
    return {"feeds": {ik: {"fullFeed": {"marketFF": {"ltpc": {"ltp": ltp, "ltt": str(ms), "ltq": "5"}}}}}}


def test_no_db_io_or_kairos_hook_while_holding_cache_lock():
    clock = {"now": _ist(9, 18, 10)}
    stack, b, w, written, _ = _install_feed_harness(clock)
    seen: List[bool] = []
    with stack:
        def _spy(ik, *, ltp, now=None):
            seen.append(umf._CACHE_LOCK.locked())
            return 0

        with mock.patch.object(svc, "on_kairos_ltp_tick", side_effect=_spy):
            with mock.patch.object(umf, "SessionLocal", side_effect=AssertionError("DB on ingest thread")):
                for s in range(5):
                    umf._ingest_feed_response_dict(_frame("NSE_FO|77", 100.0 + s, _ist(9, 18, 10 + s)))
        assert seen and not any(seen), "KAIROS tick hook ran while _CACHE_LOCK was held"
        assert w.metrics()["pending"] >= 1  # persistence queued for the writer thread
        m = umf.feed_metrics()
        assert m["frames"] >= 5


def test_stale_generation_frames_are_dropped():
    with mock.patch.object(umf, "_FEED_GEN", 7):
        before = int(umf._FEED_METRICS.get("stale_generation_frames_dropped") or 0)
        with mock.patch.object(umf, "_ingest_feed_response_dict", side_effect=AssertionError("ingested")):
            umf._decode_and_ingest(b"\x00", gen=6)
        assert int(umf._FEED_METRICS["stale_generation_frames_dropped"]) == before + 1


def test_slot_replenishment_resubscribes_incrementally_without_restart():
    sent: List[Dict[str, Any]] = []
    loop = asyncio.new_event_loop()
    lt = threading.Thread(target=loop.run_forever, daemon=True)
    lt.start()
    stop = threading.Event()
    feed_thread = threading.Thread(target=stop.wait, name="test-feed", daemon=True)
    feed_thread.start()

    class _WS:
        async def send(self, data):
            import json

            sent.append(json.loads(data.decode("utf-8")))

    old = ["NSE_FO|1", "NSE_FO|2", "NSE_FO|3"]
    new = ["NSE_FO|1", "NSE_FO|2", "NSE_FO|4"]
    try:
        with ExitStack() as st:
            st.enter_context(mock.patch.object(umf, "_FEED_THREAD", feed_thread))
            st.enter_context(mock.patch.object(umf, "_FEED_GEN", 3))
            st.enter_context(mock.patch.object(umf, "_LAST_KEYS_SIG", tuple(old)))
            st.enter_context(
                mock.patch.object(umf, "_FEED_CONN", {"gen": 3, "loop": loop, "ws": _WS(), "subscribed": set(old)})
            )
            st.enter_context(mock.patch.object(umf, "_thread_main", side_effect=AssertionError("full restart")))
            restarts = int(umf._FEED_METRICS.get("full_restarts") or 0)
            umf._start_feed_thread(new)
            assert umf._FEED_THREAD is feed_thread  # same feed, no reconnect
            assert int(umf._FEED_METRICS.get("full_restarts") or 0) == restarts
        methods = [(m["method"], tuple(m["data"]["instrumentKeys"])) for m in sent]
        assert ("unsub", ("NSE_FO|3",)) in methods
        assert ("sub", ("NSE_FO|4",)) in methods
    finally:
        stop.set()
        loop.call_soon_threadsafe(loop.stop)
        lt.join(2)


# ---------------------------------------------------------------------------
# C4 detection timing
# ---------------------------------------------------------------------------

def _bear_bars() -> List[Dict[str, Any]]:
    return [
        {"timestamp": "2026-12-16T09:15:00+05:30", "open": 100.0, "high": 100.5, "low": 99.0, "close": 99.2, "volume": 5000, "candle_source": "rest_v3"},
        {"timestamp": "2026-12-16T09:20:00+05:30", "open": 99.1, "high": 99.3, "low": 98.2, "close": 98.5, "volume": 4000, "candle_source": "rest_v3"},
    ]


def test_late_c4_is_confirmed_but_late_and_not_tradable_and_preserved():
    res = evaluate_stage2(
        BIAS_BEARISH, _bear_bars(), session_date=TD, now_ist=_ist(9, 31, 29), evaluated_at=_ist(9, 31, 29)
    )
    assert res["stage2_state"] == S2_CONFIRMED_SELL  # rule outcome unchanged
    assert res["signal_at"] == _ist(9, 25)
    assert res["c4_candle_close_at"] == _ist(9, 25)
    assert res["detected_at"] == _ist(9, 31, 29)
    assert res["detection_lag_ms"] == 389_000
    assert res["signal_late"] is True and res["tradable"] is False
    assert all(e["detected_at"] == _ist(9, 31, 29) for e in res["events"])

    prev = dict(res)
    prev.pop("events")
    again = evaluate_stage2(
        BIAS_BEARISH, _bear_bars(), session_date=TD, now_ist=_ist(9, 32, 3), existing_state=prev, evaluated_at=_ist(9, 32, 3)
    )
    assert again["evaluation_status"] == "TERMINAL"
    assert again["signal_late"] is True and again["tradable"] is False
    assert again["detected_at"] == _ist(9, 31, 29) and again["detection_lag_ms"] == 389_000

    frozen = evaluate_stage2(
        BIAS_BEARISH, _bear_bars(), session_date=TD, now_ist=_ist(9, 46), existing_state=prev, frozen=True
    )
    assert frozen["signal_late"] is True and frozen["tradable"] is False


def test_on_time_c4_is_tradable_and_window_unchanged():
    res = evaluate_stage2(
        BIAS_BEARISH, _bear_bars(), session_date=TD, now_ist=_ist(9, 25, 3), evaluated_at=_ist(9, 25, 3)
    )
    assert res["stage2_state"] == S2_CONFIRMED_SELL
    assert res["detection_lag_ms"] == 3_000
    assert res["signal_late"] is False and res["tradable"] is True


def test_paper_entry_refused_for_late_signal():
    stock = {
        "symbol": "ITC",
        "bias": BIAS_BEARISH,
        "stage2_state": S2_CONFIRMED_SELL,
        "signal_late": True,
        "tradable": False,
        "detection_lag_ms": 389_000,
        "ltp": 98.0,
    }
    with ExitStack() as st:
        st.enter_context(mock.patch.object(svc, "ensure_tables"))
        st.enter_context(mock.patch.object(svc, "get_stage2_session", return_value={"frozen": False}))
        st.enter_context(mock.patch.object(svc, "list_stocks_for_date", return_value=[stock]))
        try:
            svc.open_tracked_trade(trade_date=TD, symbol="ITC", trade_type="PAPER", now_ist=_ist(9, 30))
        except ValueError as exc:
            assert "late" in str(exc).lower()
        else:
            raise AssertionError("late signal must not be eligible for entry")


# ---------------------------------------------------------------------------
# Bounded, honest, per-date freeze + watchdog + exit monitor
# ---------------------------------------------------------------------------

class _FakeLocks:
    def __init__(self):
        self.held: set = set()

    def try_lock(self, key):
        if key in self.held:
            return False
        self.held.add(key)
        return True

    def unlock(self, key):
        self.held.discard(key)


def _freeze_patches(st: ExitStack, *, clock, locks: _FakeLocks, eval_fn, persisted: List[Dict[str, Any]], status_marks):
    rows = [{"symbol": "ITC", "bias": BIAS_BEARISH, "stage2_state": S2_CONFIRMED_SELL}]
    st.enter_context(mock.patch.object(svc, "ensure_tables"))
    st.enter_context(mock.patch.object(svc, "_now_ist", side_effect=clock))
    st.enter_context(mock.patch.object(svc, "try_advisory_lock", side_effect=locks.try_lock))
    st.enter_context(mock.patch.object(svc, "advisory_unlock", side_effect=locks.unlock))
    st.enter_context(mock.patch.object(svc, "advisory_lock_status", return_value={"held": True}))
    st.enter_context(mock.patch.object(svc, "get_stage2_session", return_value={"frozen": False}))
    st.enter_context(mock.patch.object(svc, "ensure_stage2_selection", return_value=(rows, {})))
    st.enter_context(mock.patch.object(svc, "list_stocks_for_date", return_value=rows))
    st.enter_context(mock.patch.object(svc, "_evaluate_and_persist_selected", side_effect=eval_fn))
    st.enter_context(mock.patch.object(svc, "arm_kairos_ws"))
    st.enter_context(
        mock.patch.object(svc, "mark_stage2_freeze_status", side_effect=lambda *a, **k: status_marks.append((a, k)) or 1)
    )

    def _persist(td, **kw):
        persisted.append(kw)
        return {"frozen": True, "frozen_at": kw["frozen_at"].isoformat(), "freeze_on_time": kw["freeze_on_time"],
                "missed_freeze": kw["missed_freeze"]}

    st.enter_context(mock.patch.object(svc, "persist_stage2_freeze", side_effect=_persist))


def test_freeze_bounded_when_final_eval_hangs_and_timestamps_honest():
    release = threading.Event()
    t0 = time.monotonic()
    base = _ist(9, 45, 2)
    clock = lambda: base + timedelta(seconds=time.monotonic() - t0)  # noqa: E731
    persisted: List[Dict[str, Any]] = []
    marks: List[Any] = []

    def _hang(*a, **k):
        release.wait(10)
        return {"evaluated": 0}

    try:
        with ExitStack() as st:
            _freeze_patches(st, clock=clock, locks=_FakeLocks(), eval_fn=_hang, persisted=persisted, status_marks=marks)
            res = svc.freeze_stage2_session(trade_date=TD, freeze_trigger="scheduled", final_eval_budget_sec=0.4)
        elapsed = time.monotonic() - t0
    finally:
        release.set()
    assert res["ok"] and not res.get("skipped")
    assert elapsed < 0.4 + 1.5
    kw = persisted[0]
    assert kw["frozen_at"] > base  # persist wall clock, not the job start
    assert abs((kw["freeze_started_at"] - base).total_seconds()) < 0.1
    assert (kw["frozen_at"] - kw["freeze_started_at"]).total_seconds() >= 0.4
    assert kw["freeze_on_time"] is True and kw["final_eval_partial"] is True
    assert res["final_eval"]["timed_out"] is True
    assert marks and marks[0][0][1] == "IN_PROGRESS"


def test_freeze_on_time_is_computed_at_persist_not_job_start():
    """16-Dec: job started 09:45:02 but would have persisted hours later as 'on time'."""
    calls = {"n": 0}

    def clock():
        calls["n"] += 1
        return _ist(9, 45, 2) if calls["n"] == 1 else _ist(17, 53, 29)

    persisted: List[Dict[str, Any]] = []
    with ExitStack() as st:
        _freeze_patches(
            st, clock=clock, locks=_FakeLocks(), eval_fn=lambda *a, **k: {"evaluated": 1},
            persisted=persisted, status_marks=[],
        )
        svc.freeze_stage2_session(trade_date=TD, freeze_trigger="scheduled")
    kw = persisted[0]
    assert kw["frozen_at"] == _ist(17, 53, 29)
    assert kw["freeze_on_time"] is False and kw["missed_freeze"] is True
    assert kw["freeze_started_at"] == _ist(9, 45, 2)


def test_next_day_freeze_not_blocked_by_previous_day_lock():
    locks = _FakeLocks()
    locks.held.add(freeze_lock_key(TD))  # 16-Dec freeze stuck holding its lock
    nxt = TD + timedelta(days=1)
    assert freeze_lock_key(nxt) != freeze_lock_key(TD)
    persisted: List[Dict[str, Any]] = []
    with ExitStack() as st:
        _freeze_patches(
            st, clock=lambda: _ist(9, 45, 3, d=nxt), locks=locks,
            eval_fn=lambda *a, **k: {"evaluated": 1}, persisted=persisted, status_marks=[],
        )
        stuck = svc.freeze_stage2_session(trade_date=TD, freeze_trigger="watchdog")
        res = svc.freeze_stage2_session(trade_date=nxt, freeze_trigger="scheduled")
    assert stuck.get("skipped") is True
    assert res["ok"] and not res.get("skipped")
    assert persisted and persisted[0]["freeze_on_time"] is True
    assert freeze_lock_key(nxt) not in locks.held  # released in finally


def test_freeze_lock_released_when_freeze_raises():
    locks = _FakeLocks()
    marks: List[Any] = []
    with ExitStack() as st:
        _freeze_patches(
            st, clock=lambda: _ist(9, 45, 2), locks=locks,
            eval_fn=lambda *a, **k: {"evaluated": 1}, persisted=[], status_marks=marks,
        )
        st.enter_context(mock.patch.object(svc, "persist_stage2_freeze", side_effect=RuntimeError("db gone")))
        try:
            svc.freeze_stage2_session(trade_date=TD)
        except RuntimeError:
            pass
    assert locks.held == set()
    assert any(a[1] == "FAILED" for a, _k in marks)
    assert svc.freeze_run_status(TD) is None


def test_watchdog_waits_for_live_freeze_and_recovers_stuck_one():
    stop = threading.Event()
    th = threading.Thread(target=stop.wait, daemon=True)
    th.start()
    run = {
        "trade_date": TD.isoformat(), "trigger": "scheduled", "started_at": _ist(9, 45, 2).isoformat(),
        "started_mono": time.monotonic() - 10, "thread": th, "phase": "final_eval", "cancel": threading.Event(),
    }
    persisted: List[Dict[str, Any]] = []
    marks: List[Any] = []
    try:
        with ExitStack() as st:
            _freeze_patches(
                st, clock=lambda: _ist(9, 46), locks=_FakeLocks(),
                eval_fn=lambda *a, **k: {}, persisted=persisted, status_marks=marks,
            )
            st.enter_context(mock.patch.dict(svc._FREEZE_RUNS, {TD.isoformat(): run}, clear=True))
            live = svc.freeze_watchdog_tick(now_ist=_ist(9, 46))
            assert live["action"] == "wait_live" and not persisted

            run["started_mono"] = time.monotonic() - 500
            res = svc.freeze_watchdog_tick(now_ist=_ist(9, 53, 22))
    finally:
        stop.set()
    assert res["action"] == "fallback_freeze"
    assert run["cancel"].is_set()
    assert any(a[1] == "FAILED" for a, _k in marks)
    kw = persisted[0]
    assert kw["freeze_trigger"] == "watchdog_fallback"
    assert kw["final_eval_partial"] is True and kw["freeze_on_time"] is False


def test_abandoned_advisory_lock_is_reaped_when_owner_thread_died():
    dead = threading.Thread(target=lambda: None)
    dead.start()
    dead.join()
    closed = []

    class _Conn:
        def execute(self, *a, **k):
            return mock.Mock(scalar=lambda: True)

        def close(self):
            closed.append(True)

    key = freeze_lock_key(TD)
    with mock.patch.dict(kpers._ADVISORY_LOCK_CONNS, {key: _Conn()}):
        with mock.patch.dict(kpers._ADVISORY_LOCK_META, {key: {"thread": dead, "acquired_mono": 0.0}}):
            assert kpers.advisory_lock_status(key)["owner_alive"] is False
            assert kpers._reap_abandoned_advisory_lock(key) is True
            assert key not in kpers._ADVISORY_LOCK_CONNS
    assert closed == [True]


def test_exit_monitor_runs_while_freeze_is_stuck():
    release = threading.Event()
    persisted: List[Dict[str, Any]] = []
    calls: List[Any] = []
    with ExitStack() as st:
        _freeze_patches(
            st, clock=lambda: _ist(9, 45, 2), locks=_FakeLocks(),
            eval_fn=lambda *a, **k: (release.wait(10), {"evaluated": 0})[1], persisted=persisted, status_marks=[],
        )
        st.enter_context(
            mock.patch.object(
                svc, "run_active_trades_1m_update",
                side_effect=lambda td, **k: calls.append(td) or {"active_trades": 1, "updated": 1, "breached": 1},
            )
        )
        fz = threading.Thread(
            target=svc.freeze_stage2_session, kwargs={"trade_date": TD, "final_eval_budget_sec": 30.0}, daemon=True
        )
        fz.start()
        time.sleep(0.1)
        assert svc.freeze_run_status(TD)["alive"] is True  # freeze is stuck in final eval
        with mock.patch.object(ksched, "should_skip_scheduled_market_jobs_ist", return_value=False):
            with mock.patch.object(ksched, "_within_session", return_value=True):
                for _ in range(3):
                    ksched._job_exit_monitor()
        hb = svc.exit_monitor_heartbeat()
        release.set()
        fz.join(5)
    assert len(calls) == 3
    assert hb["ok"] is True and hb["source"] == "exit_monitor_job" and hb["breached"] == 1


def test_scheduler_registers_independent_exit_monitor_job():
    if ksched._scheduler is not None and getattr(ksched._scheduler, "running", False):
        assert "kairos_exit_monitor" in ksched.get_scheduler_health()["jobs"]
        return
    try:
        with mock.patch("backend.services.kairos.persistence.ensure_tables"):
            with mock.patch("backend.services.kairos.service.sync_active_trades_cache", return_value=0):
                ksched.start_kairos_scheduler()
        assert "kairos_exit_monitor" in ksched.get_scheduler_health()["jobs"]
    finally:
        ksched.stop_kairos_scheduler()


def test_cycle_deadline_and_per_symbol_persistence_and_clock():
    selected = [
        {"symbol": s, "bias": BIAS_BEARISH, "fut_instrument_key": f"NSE_FO|{i}"}
        for i, s in enumerate(["A", "SLOW", "C"])
    ]
    t0 = time.monotonic()
    base = _ist(9, 17, 3)
    clock = lambda: base + timedelta(seconds=time.monotonic() - t0)  # noqa: E731
    persisted: List[Dict[str, Any]] = []

    def _slow_5m(ux, ik, td, now_ist):
        if ik == "NSE_FO|1":
            time.sleep(0.3)
        return []

    with ExitStack() as st:
        st.enter_context(mock.patch.object(svc, "_now_ist", side_effect=clock))
        st.enter_context(mock.patch.object(svc, "sector_badges_for_symbols", return_value={}))
        st.enter_context(mock.patch.object(svc, "record_stage2_events", return_value=0))
        st.enter_context(
            mock.patch.object(svc, "update_stock_live_states", side_effect=lambda td, ups: persisted.extend(ups))
        )
        st.enter_context(mock.patch.object(svc, "_upstox_service", return_value=object()))
        st.enter_context(mock.patch.object(svc, "_fetch_rest_5m_bars", side_effect=_slow_5m))
        st.enter_context(mock.patch.object(umf, "get_ws_live_snapshot", return_value=None))
        res = svc._evaluate_and_persist_selected(
            TD, selected, now_ist=_ist(9, 25, 3), allow_rest_fallback=True,
            evaluated_at=base, deadline_mono=time.monotonic() + 0.15,
        )
    assert res["deadline_hit"] is True
    assert [p["symbol"] for p in persisted] == ["A", "SLOW"]  # persisted one by one; C left for next cycle
    assert persisted[1]["evaluated_at"] > persisted[0]["evaluated_at"]  # per-symbol wall clock


def test_freeze_display_status_frozen_only_from_db():
    s = svc.freeze_display_status
    with mock.patch.dict(svc._FREEZE_RUNS, {}, clear=True):
        assert s(TD, {"frozen": False}, now=_ist(9, 30))["freeze_status"] == "NOT_DUE"
        assert s(TD, {"frozen": False}, now=_ist(9, 44, 10))["freeze_status"] == "PENDING"
        assert s(TD, {"frozen": False, "freeze_status": "FROZEN"}, now=_ist(9, 50))["freeze_status"] == "PENDING"
        assert s(TD, {"frozen": True, "freeze_on_time": True}, now=_ist(9, 46))["freeze_status"] == "FROZEN"
        assert s(TD, {"frozen": True, "freeze_on_time": False}, now=_ist(18, 0))["freeze_status"] == "FROZEN_LATE"
        ip = {"frozen": False, "freeze_status": "IN_PROGRESS", "freeze_started_at": _ist(9, 45, 2).isoformat()}
        assert s(TD, ip, now=_ist(9, 45, 30))["freeze_status"] == "IN_PROGRESS"
        assert s(TD, ip, now=_ist(9, 50))["freeze_status"] == "FAILED"  # persisted IN_PROGRESS gone stale
        failed = {"frozen": False, "freeze_status": "FAILED", "freeze_failure_reason": "stuck"}
        assert s(TD, failed, now=_ist(9, 50))["freeze_status"] == "FAILED"
        missed = s(TD, {"frozen": False}, now=_ist(20, 10))
        assert missed["freeze_status"] == "FAILED"
        assert missed["freeze_failure_reason"].startswith("MISSED")
        assert s(TD, failed, now=_ist(20, 10))["freeze_failure_reason"] == "stuck"


def test_live_page_view_never_freezes_past_date_or_after_close():
    allowed = svc._lazy_live_freeze_allowed
    unfrozen = {"frozen": False}
    with mock.patch.dict(svc._FREEZE_RUNS, {}, clear=True):
        assert allowed(TD, _ist(10, 0), unfrozen, True) is True
        assert allowed(TD, _ist(20, 10), unfrozen, True) is False  # 16-Dec evening: record left as-is
        next_day = _ist(10, 0, d=date(2026, 12, 17))
        assert allowed(TD, next_day, unfrozen, True) is False  # past trade date
        assert allowed(TD, _ist(9, 40), unfrozen, True) is False
        assert allowed(TD, _ist(10, 0), {"frozen": True}, True) is False
        assert allowed(TD, _ist(10, 0), unfrozen, False) is False
        run = svc._register_freeze_run(TD, "scheduled", _ist(9, 45, 2))
        try:
            assert allowed(TD, _ist(10, 0), unfrozen, True) is False  # live run owns the freeze
        finally:
            svc._finish_freeze_run(TD, run, "done")


def test_kairos_tick_hook_backs_off_when_trade_cache_reload_fails():
    calls = {"n": 0}

    def _boom(*a, **k):
        calls["n"] += 1
        raise RuntimeError("db down")

    with mock.patch.object(svc, "list_kairos_trades", side_effect=_boom):
        with mock.patch.object(svc, "_ACTIVE_TRADES_LOADED_DATE", None):
            with mock.patch.object(svc, "_ACTIVE_TRADES_RETRY_AFTER_MONO", 0.0):
                for _ in range(200):
                    svc.on_kairos_ltp_tick("NSE_FO|1", ltp=100.0, now=_ist(9, 20))
    assert calls["n"] == 1
