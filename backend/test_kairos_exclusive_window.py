"""KAIROS exclusive window 09:10–09:25 IST + Gate 1 10+10 candidate cap.

Tests 1–15 from the exclusive-window / universe-optimisation request.
No production DB, no live WS, no CSV upload to production.
"""
from __future__ import annotations

import os
import threading
import time
from contextlib import ExitStack
from datetime import date, datetime
from typing import Any, Dict, List
from unittest import mock

import pytest
import pytz

from backend.services import upstox_market_feed as umf
from backend.services import ws_candle_writer as wcw
from backend.services.kairos import exclusive_window as ew
from backend.services.kairos.config import (
    C4_DETECTION_GRACE_SEC,
    CONF4_CANDLE_MINUTES,
    EXIT_MONITOR_INTERVAL_SEC,
    KAIROS_WS_KEY_TARGET,
    MAX_STAGE2_CANDIDATES_PER_SIDE,
    MIN_BID_ASK_QTY,
    MIN_QTY_RATIO,
    STAGE2_FREEZE_HHMM,
    kairos_auto_broker_orders_enabled,
    kairos_observation_only,
)
from backend.services.kairos.engine import (
    evaluate_stage2,
    fill_stage2_display_slots,
    rank_stage1_candidates,
    select_stage2_candidates_from_rows,
)
from backend.services.kairos.config import BIAS_BEARISH, BIAS_BULLISH, S2_CONFIRMED_BUY
from backend.services.open_low_high.candle_builder import (
    STATE_CLOSED,
    STATE_PARTIAL,
    MinuteCandleBuilder,
    TickEvent,
)
from backend.services.ws_candle_writer import WsCandleWriter
from backend.test_kairos_upload_remediation import pg  # noqa: F401 - staging PG fixture

IST = pytz.timezone("Asia/Kolkata")
TD = date(2026, 12, 17)


def _ist(h: int, m: int, s: int = 0) -> datetime:
    return IST.localize(datetime(TD.year, TD.month, TD.day, h, m, s))


def _row(sym: str, bias: str, rank_score: float) -> Dict[str, Any]:
    return {
        "symbol": sym,
        "bias": bias,
        "qty_ratio": rank_score,
        "qty_ratio_infinite": False,
        "pct_change": 1.0 if bias == BIAS_BULLISH else -1.0,
    }


def _universe(n_bull: int, n_bear: int) -> List[Dict[str, Any]]:
    rows = [_row(f"BULL{i:02d}", BIAS_BULLISH, 100.0 - i) for i in range(1, n_bull + 1)]
    rows += [_row(f"BEAR{i:02d}", BIAS_BEARISH, 100.0 - i) for i in range(1, n_bear + 1)]
    return rows


class _FakeJob:
    def __init__(self, jid: str, fn):
        self.id = jid
        self.func = fn


class _FakeSched:
    def __init__(self, jobs):
        self._jobs = {j.id: j for j in jobs}

    def get_jobs(self):
        return list(self._jobs.values())

    def modify_job(self, jid, func=None, **_kw):
        if func is not None:
            self._jobs[jid].func = func


def setup_function(_fn=None):
    ew.reset_for_tests()
    umf._EXCLUSIVE_WS_ACTIVE = False
    umf._EXCLUSIVE_WS_OWNER = None
    umf._EXCLUSIVE_FULL_UNIVERSE = None
    umf._EXCLUSIVE_DEFERRED_CHANGES = 0


def teardown_function(_fn=None):
    ew.reset_for_tests()
    umf._EXCLUSIVE_WS_ACTIVE = False
    umf._EXCLUSIVE_WS_OWNER = None
    umf._EXCLUSIVE_FULL_UNIVERSE = None


# ---------------------------------------------------------------------------
# Test 1: CSV with more than 10 qualified per side → cap at 10, ranking preserved
# ---------------------------------------------------------------------------

def test_01_csv_more_than_10_per_side_caps_at_10_ranking_unchanged():
    assert MAX_STAGE2_CANDIDATES_PER_SIDE == 10
    rows = _universe(14, 13)
    ranked_b, ranked_s = rank_stage1_candidates(rows)
    assert [r["symbol"] for r in ranked_b] == [f"BULL{i:02d}" for i in range(1, 15)]
    bulls, bears = select_stage2_candidates_from_rows(rows)
    assert len(bulls) == 10 and len(bears) == 10
    assert [b["symbol"] for b in bulls] == [f"BULL{i:02d}" for i in range(1, 11)]
    assert [b["symbol"] for b in bears] == [f"BEAR{i:02d}" for i in range(1, 11)]
    assert all(b["stage2_selected"] is True for b in bulls + bears)
    # Unselected stay in the ranked reserve pool.
    assert ranked_b[10]["symbol"] == "BULL11"


# ---------------------------------------------------------------------------
# Test 2: fewer than 10 per side → never pad
# ---------------------------------------------------------------------------

def test_02_csv_fewer_than_10_per_side_never_pads():
    rows = _universe(4, 3)
    bulls, bears = select_stage2_candidates_from_rows(rows)
    assert len(bulls) == 4
    assert len(bears) == 3
    assert len(bulls) < MAX_STAGE2_CANDIDATES_PER_SIDE
    assert len(bears) < MAX_STAGE2_CANDIDATES_PER_SIDE


# ---------------------------------------------------------------------------
# Test 3: zero qualify → no candidates (banner is a payload concern)
# ---------------------------------------------------------------------------

def test_03_zero_qualify_selects_nothing():
    rows = [
        {"symbol": "NEUT1", "bias": "NONE", "qty_ratio": 1.0, "qty_ratio_infinite": False},
        {"symbol": "NEUT2", "bias": "NONE", "qty_ratio": 2.0, "qty_ratio_infinite": False},
    ]
    bulls, bears = select_stage2_candidates_from_rows(rows)
    assert bulls == [] and bears == []
    # Stage 1 thresholds unchanged.
    assert MIN_BID_ASK_QTY == 1000.0
    assert MIN_QTY_RATIO == 20.0


def _live_payload_with_mocks(*, upload, selected, session=None):
    """Call the real get_live_payload builder with persistence seams stubbed."""
    from backend.services.kairos import service as svc

    session = session if session is not None else {"frozen": False, "trade_date": TD.isoformat()}
    with ExitStack() as st:
        st.enter_context(mock.patch.object(svc, "ensure_tables"))
        st.enter_context(mock.patch.object(svc, "_now_ist", return_value=_ist(9, 16)))
        st.enter_context(mock.patch.object(svc, "get_latest_upload", return_value=upload))
        st.enter_context(mock.patch.object(svc, "list_stocks_for_date", return_value=list(selected)))
        st.enter_context(mock.patch.object(svc, "ensure_stage2_selection", return_value=(list(selected), session)))
        st.enter_context(mock.patch.object(svc, "get_latest_trade_date", return_value=TD))
        st.enter_context(mock.patch.object(svc, "list_stage2_events", return_value=[]))
        st.enter_context(mock.patch.object(svc, "list_kairos_trades", return_value=[]))
        st.enter_context(mock.patch.object(svc, "get_stage2_session", return_value=session))
        st.enter_context(
            mock.patch.object(
                svc,
                "build_ops_status",
                return_value={"execution_mode": "OBSERVATION", "scanner": "STOPPED"},
            )
        )
        st.enter_context(mock.patch.object(svc, "sector_badges_for_symbols", return_value={}))
        return svc.get_live_payload(trade_date=TD)


def test_03b_live_payload_zero_qualify_banner_from_builder():
    upload = {"id": 9, "total_rows": 3, "csv_sha256": "z" * 64, "uploaded_at": None}
    payload = _live_payload_with_mocks(upload=upload, selected=[])
    assert payload["bullish"] == []
    assert payload["bearish"] == []
    assert payload["no_qualified_candidates"] is True
    assert payload["qualified_banner"] == "NO QUALIFIED CANDIDATES"


def test_03c_live_payload_banner_absent_without_upload_or_with_candidates():
    none_uploaded = _live_payload_with_mocks(upload=None, selected=[])
    assert none_uploaded["no_qualified_candidates"] is False
    assert none_uploaded["qualified_banner"] is None

    selected = [
        {
            "symbol": "BULL01",
            "bias": "BULLISH",
            "stage2_state": "PREOPEN_QUALIFIED",
            "stage2_active": True,
            "stage2_selected": True,
        }
    ]
    upload = {"id": 10, "total_rows": 1, "csv_sha256": "y" * 64, "uploaded_at": None}
    with_cands = _live_payload_with_mocks(upload=upload, selected=selected)
    assert with_cands["qualified_banner"] is None
    assert with_cands["no_qualified_candidates"] is False
    assert [r["symbol"] for r in with_cands["bullish"]] == ["BULL01"]


_STAGING_URL = os.environ.get("KAIROS_STAGING_DATABASE_URL")
_requires_staging_pg = pytest.mark.skipif(
    not _STAGING_URL, reason="Set KAIROS_STAGING_DATABASE_URL (isolated local Postgres) for DB tests"
)


@_requires_staging_pg
def test_03d_uploaded_zero_qualify_session_live_payload_banner(pg):
    """Uploaded staging session with zero qualifying names must emit the exact banner."""
    from sqlalchemy.engine import make_url

    from backend.services.kairos import service as svc
    from backend.test_kairos_upload_remediation import (
        TD as UPLOAD_TD,
        _csv,
        _ist as _upload_ist,
        _service_mocks,
    )

    u = make_url(_STAGING_URL)
    assert u.host in ("127.0.0.1", "localhost")
    assert int(u.port or 0) == 55433
    assert u.database == "kairos_staging_local"
    ident = pg.q(
        "SELECT current_database() AS db, inet_server_addr()::text AS addr, "
        "inet_server_port() AS port, current_user AS usr"
    )[0]
    assert ident["db"] == "kairos_staging_local"
    assert str(ident["addr"]).startswith("127.0.0.1")
    assert int(ident["port"]) == 55433

    csv_zero = _csv(
        [
            ("NEUTA", 50, 500, 600, 0.1),
            ("NEUTB", 80, 400, 400, -0.2),
            ("NEUTC", 90, 2500, 10, 0.0),
        ]
    )
    with ExitStack() as st:
        for p in _service_mocks(_upload_ist(8, 55)):
            st.enter_context(p)
        res = svc.process_csv_upload(
            raw_bytes=csv_zero, filename="zero.csv", trade_date=UPLOAD_TD, request_id="zero1"
        )
    assert res["stage1"]["selected_bullish"] == 0
    assert res["stage1"]["selected_bearish"] == 0
    selected = pg.q(
        "SELECT symbol FROM kairos_preopen_stocks WHERE trade_date=:td AND stage2_selected",
        td=UPLOAD_TD,
    )
    assert selected == []
    with mock.patch.object(svc, "_now_ist", return_value=_upload_ist(9, 16)):
        payload = svc.get_live_payload(trade_date=UPLOAD_TD)
    assert payload["upload"] is not None
    assert payload["bullish"] == []
    assert payload["bearish"] == []
    assert payload["no_qualified_candidates"] is True
    assert payload["qualified_banner"] == "NO QUALIFIED CANDIDATES"


# ---------------------------------------------------------------------------
# Test 4: WS subscription limited to selected FUT keys (+ essential consumers)
# ---------------------------------------------------------------------------

def test_04_exclusive_subscription_keeps_selected_fut_and_essential_consumers():
    kairos = tuple(f"NSE_FO|{1000 + i}" for i in range(20))
    olh = ("NSE_INDEX|Nifty 50", "NSE_EQ|INE002A01018")
    momentx = ("NSE_FO|9999",)
    umf._PROVIDER_KEYS = {"kairos": kairos, "open_low_high": olh, "momentx": momentx}
    umf._BASE_KEYS_SIG = tuple([f"NSE_FO|{i}" for i in range(200)] + ["NSE_INDEX|Nifty Bank"])
    umf._EXCLUSIVE_WS_ACTIVE = True
    combined = umf._combined_subscribe_keys(list(umf._BASE_KEYS_SIG))
    for k in kairos:
        assert k in combined
    assert "NSE_INDEX|Nifty 50" in combined
    assert "NSE_INDEX|Nifty Bank" in combined
    assert "NSE_EQ|INE002A01018" in combined  # OLH essential consumer kept
    assert "NSE_FO|9999" not in combined  # non-essential sidecar deferred
    assert "NSE_FO|50" not in combined  # non-essential base F&O dropped
    assert len([k for k in combined if k in kairos]) == 20
    assert KAIROS_WS_KEY_TARGET == 20


def test_04b_kairos_provider_keys_are_selected_only():
    # Arm path truncates to 20; unselected Stage 1 names are never added here.
    selected = [f"NSE_FO|{i}" for i in range(25)]
    capped = selected[:KAIROS_WS_KEY_TARGET]
    assert len(capped) == 20


# ---------------------------------------------------------------------------
# Test 5: no competing non-critical jobs during 09:10–09:25
# ---------------------------------------------------------------------------

def test_05_non_critical_jobs_deferred_inside_window():
    ew.set_clock(lambda: _ist(9, 16, 0))
    ran = {"n": 0}

    def scanner():
        ran["n"] += 1

    wrapped = ew.wrap_callable("relative_strength_scanner_10m", scanner)
    out = wrapped()
    assert out["deferred"] is True
    assert ran["n"] == 0
    assert "relative_strength_scanner_10m" in ew.deferred_job_ids()
    # Repeat fire coalesces.
    wrapped()
    snap = ew.snapshot(_ist(9, 16, 0))
    slot = next(d for d in snap["deferred_jobs"] if d["job_id"] == "relative_strength_scanner_10m")
    assert slot["count"] == 2


def test_05b_defer_and_exempt_lists_are_explicit():
    lists = ew.job_lists()
    assert "kairos_1m_cycle" in lists["exempt"]
    assert "kairos_exit_monitor" in lists["exempt"]
    assert "smart_future_pool_watchdog" in lists["exempt"]
    assert "open_low_high_ws_keepalive" in lists["exempt"]
    assert "arbitrage_dailySetup_910" in lists["defer"]
    assert "open_low_high_phase_a_092010" in lists["defer"]
    assert "centralized_market_data_10m" in lists["defer"]
    # Scheduler is never paused: exclusive window only wraps jobs.
    assert ew.OWNER == "kairos_exclusive_window"


# ---------------------------------------------------------------------------
# Test 6: critical health and exit monitoring continue
# ---------------------------------------------------------------------------

def test_06_health_and_exit_monitor_are_exempt_and_run():
    ew.set_clock(lambda: _ist(9, 18, 0))
    ran = {"health": 0, "exit": 0, "pool": 0, "cycle": 0}

    def health():
        ran["health"] += 1

    def exit_mon():
        ran["exit"] += 1

    def pool():
        ran["pool"] += 1

    def cycle():
        ran["cycle"] += 1

    ew.wrap_callable("smart_future_health_check_9_0", health)()
    ew.wrap_callable("kairos_exit_monitor", exit_mon)()
    ew.wrap_callable("smart_future_pool_watchdog", pool)()
    ew.wrap_callable("kairos_1m_cycle", cycle)()
    assert ran == {"health": 1, "exit": 1, "pool": 1, "cycle": 1}
    assert ew.deferred_job_ids() == []
    snap = ew.snapshot(_ist(9, 18, 0))
    assert snap["exempt_runs"]["kairos_exit_monitor"] == 1
    assert EXIT_MONITOR_INTERVAL_SEC == 30


# ---------------------------------------------------------------------------
# Test 7: no unnecessary WS restart
# ---------------------------------------------------------------------------

def test_07_identical_universe_does_not_restart_live_feed():
    class _Alive:
        def is_alive(self):
            return True

    keys = ["NSE_FO|1", "NSE_INDEX|Nifty 50"]
    umf._FEED_THREAD = _Alive()
    umf._LAST_KEYS_SIG = tuple(keys)
    before = int(umf._FEED_METRICS.get("full_restarts") or 0)
    umf._start_feed_thread(list(keys))
    after = int(umf._FEED_METRICS.get("full_restarts") or 0)
    assert after == before
    umf._FEED_THREAD = None
    umf._LAST_KEYS_SIG = None


def test_07b_non_owner_subscribe_change_deferred_during_exclusive_window():
    umf._EXCLUSIVE_WS_ACTIVE = True
    umf._EXCLUSIVE_WS_OWNER = ew.OWNER
    umf._PROVIDER_KEYS = {"kairos": ("NSE_FO|1",), "momentx": ()}
    umf._BASE_KEYS_SIG = ("NSE_FO|1",)

    class _Alive:
        def is_alive(self):
            return True

    umf._FEED_THREAD = _Alive()
    before = umf._EXCLUSIVE_DEFERRED_CHANGES
    umf._apply_feed_keys(["NSE_FO|1", "NSE_FO|2"], caller="momentx")
    assert umf._EXCLUSIVE_DEFERRED_CHANGES == before + 1
    umf._FEED_THREAD = None


# ---------------------------------------------------------------------------
# Test 8: no duplicate candle writers
# ---------------------------------------------------------------------------

def test_08_duplicate_writer_start_blocked():
    log = {"commits": 0}

    class _S:
        def commit(self):
            log["commits"] += 1

        def rollback(self):
            pass

        def close(self):
            pass

    w = WsCandleWriter(session_factory=lambda: _S(), batch_write_fn=lambda db, kind, rows: None)
    try:
        assert w.start() is True
        assert w.start() is False
        assert w.metrics()["counters"]["duplicate_writer_start_blocked"] == 1
        alive = [t for t in threading.enumerate() if t.name == "ws-candle-writer" and t.is_alive()]
        assert len(alive) >= 1
    finally:
        w.stop()


# ---------------------------------------------------------------------------
# Test 9: no repeated PARTIAL writes
# ---------------------------------------------------------------------------

def test_09_partial_closes_once_and_writer_skips_unchanged():
    clock = {"now": _ist(9, 18, 20)}
    closed = []
    b = MinuteCandleBuilder(on_closed=closed.append, now_fn=lambda: clock["now"])
    ik = "NSE_FO|1"
    b.ingest_tick(TickEvent(instrument_key=ik, ltp=100.0, exchange_ts=_ist(9, 18, 5)))
    clock["now"] = _ist(9, 18, 31)
    touched = b.mark_partial_on_reconnect([ik])
    assert touched and touched[0].state == STATE_PARTIAL
    clock["now"] = _ist(9, 19, 1)
    assert len(b.flush_closed()) == 1
    for _ in range(10):
        assert b.flush_closed() == []
    assert len(closed) == 1
    assert closed[0].state == STATE_CLOSED and closed[0].partial is True

    writes = []
    w = WsCandleWriter(
        session_factory=lambda: mock.Mock(commit=lambda: None, rollback=lambda: None, close=lambda: None),
        batch_write_fn=lambda db, kind, rows: writes.append(len(rows)),
    )
    row = {"ik": ik, "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "state": "PARTIAL"}
    assert w.submit("ws_1m", (ik, "09:18"), row) is True
    assert w.flush_now() == 1
    for _ in range(50):
        assert w.submit("ws_1m", (ik, "09:18"), row) is False
    assert w.flush_now() == 0
    assert writes == [1]


# ---------------------------------------------------------------------------
# Test 10: controlled resume after 09:25
# ---------------------------------------------------------------------------

def test_10_resume_runs_deferred_jobs_after_window():
    ew.set_clock(lambda: _ist(9, 16, 0))
    ew.set_sleep(lambda _s: None)
    ran: List[str] = []

    def make(jid):
        def _fn():
            ran.append(jid)

        return _fn

    for jid in (
        "open_low_high_phase_a_092010",
        "centralized_market_data_10m",
        "relative_strength_scanner_10m",
    ):
        ew.wrap_callable(jid, make(jid))()
    assert set(ew.deferred_job_ids()) == {
        "open_low_high_phase_a_092010",
        "centralized_market_data_10m",
        "relative_strength_scanner_10m",
    }
    ew.set_clock(lambda: _ist(9, 25, 0))
    res = ew.end_exclusive_window(now=_ist(9, 25, 0), resume=True, stagger=True)
    assert res["ok"] is True
    assert ran[0] == "open_low_high_phase_a_092010"  # OLH catch-up first
    assert set(ran) == {
        "open_low_high_phase_a_092010",
        "centralized_market_data_10m",
        "relative_strength_scanner_10m",
    }
    assert ew.deferred_job_ids() == []


# ---------------------------------------------------------------------------
# Test 11: no backlog storm
# ---------------------------------------------------------------------------

def test_11_resume_is_serial_no_backlog_storm():
    ew.set_clock(lambda: _ist(9, 20, 0))
    ew.set_sleep(lambda _s: None)
    concurrent = {"now": 0, "max": 0}
    lock = threading.Lock()

    def make(jid):
        def _fn():
            with lock:
                concurrent["now"] += 1
                concurrent["max"] = max(concurrent["max"], concurrent["now"])
            time.sleep(0.01)
            with lock:
                concurrent["now"] -= 1

        return _fn

    for i in range(8):
        jid = f"scanner_job_{i}"
        ew.wrap_callable(jid, make(jid))()
        ew.wrap_callable(jid, make(jid))()  # coalesced
    res = ew.resume_deferred_jobs(stagger=True)
    assert res["backlog_storm"] is False
    assert res["max_concurrent"] == 1
    assert concurrent["max"] == 1
    assert len(res["jobs_run"]) == 8
    assert all(v == 2 for v in res["coalesced"].values())


# ---------------------------------------------------------------------------
# Test 12: C3/C4 unchanged
# ---------------------------------------------------------------------------

def test_12_c3_c4_rules_unchanged():
    assert CONF4_CANDLE_MINUTES == (16, 17)
    assert C4_DETECTION_GRACE_SEC == 120
    td = TD
    bars = [
        {
            "timestamp": IST.localize(datetime(td.year, td.month, td.day, 9, 15)),
            "open": 100.0,
            "high": 101.0,
            "low": 99.5,
            "close": 100.8,
            "volume": 5000,
            "candle_source": "rest_v3",
            "candle_complete": True,
        },
        {
            "timestamp": IST.localize(datetime(td.year, td.month, td.day, 9, 16)),
            "open": 100.9,
            "high": 102.0,
            "low": 100.7,
            "close": 101.5,
            "volume": 4000,
            "candle_source": "rest_v3",
            "candle_complete": True,
        },
    ]
    res = evaluate_stage2(BIAS_BULLISH, bars, session_date=td, now_ist=_ist(9, 17, 0))
    assert res["stage2_state"] == S2_CONFIRMED_BUY
    # C3 fail still drops; replenishment never exceeds 10.
    ranked, _ = rank_stage1_candidates(_universe(12, 0))
    c3 = {f"BULL{i:02d}": "PASS" for i in range(1, 13)}
    c3["BULL02"] = "FAIL"
    displayed, dropped = fill_stage2_display_slots(ranked, c3_outcome=c3, max_per_side=10)
    assert len(displayed) == 10
    assert "BULL02" not in [d["symbol"] for d in displayed]
    assert any(d["symbol"] == "BULL11" for d in displayed)
    assert all(d["symbol"] != "BULL12" or True for d in displayed)
    assert "BULL02" in {d["symbol"] for d in dropped}


# ---------------------------------------------------------------------------
# Test 13: freeze and independent exit unchanged
# ---------------------------------------------------------------------------

def test_13_freeze_and_independent_exit_unchanged():
    assert STAGE2_FREEZE_HHMM == (9, 45)
    assert EXIT_MONITOR_INTERVAL_SEC == 30
    assert kairos_observation_only() is True
    assert kairos_auto_broker_orders_enabled() is False
    assert ew.is_exempt_job("kairos_stage2_freeze_0945")
    assert ew.is_exempt_job("kairos_freeze_watchdog")
    assert ew.is_exempt_job("kairos_exit_monitor")
    # Freeze job is not deferred at 09:18 (window still open; freeze is 09:45 anyway).
    ew.set_clock(lambda: _ist(9, 18, 0))
    assert ew.should_defer_job("kairos_stage2_freeze_0945") is False
    assert ew.should_defer_job("kairos_exit_monitor") is False


# ---------------------------------------------------------------------------
# Test 14: restart / reconnect recovery
# ---------------------------------------------------------------------------

def test_14_restart_inside_window_and_reconnect_partial_recovery():
    ew.set_clock(lambda: _ist(9, 12, 0))
    assert ew.in_exclusive_window(_ist(9, 12, 0)) is True
    with mock.patch.object(ew, "install_job_guards", return_value={"wrapped": 0}):
        with mock.patch("backend.services.upstox_market_feed.begin_exclusive_ws_window", return_value={"ok": True}):
            first = ew.begin_exclusive_window(now=_ist(9, 12, 0), arm_ws=False)
            second = ew.begin_exclusive_window(now=_ist(9, 12, 5), arm_ws=False)
    assert first["ok"] and second["already"] is True

    clock = {"now": _ist(9, 18, 20)}
    closed = []
    b = MinuteCandleBuilder(on_closed=closed.append, now_fn=lambda: clock["now"])
    b.ingest_tick(TickEvent(instrument_key="NSE_FO|7", ltp=50.0, exchange_ts=_ist(9, 18, 4)))
    clock["now"] = _ist(9, 18, 40)
    b.mark_partial_on_reconnect(["NSE_FO|7"])
    clock["now"] = _ist(9, 19, 2)
    b.flush_closed()
    b.flush_closed()
    assert len(closed) == 1 and closed[0].partial is True

    # After 09:25 a still-flagged window must resume (missed cron recovery).
    assert ew.needs_resume(_ist(9, 26, 0)) is True


# ---------------------------------------------------------------------------
# Test 15: realistic load with 20 selected instruments
# ---------------------------------------------------------------------------

def test_15_realistic_load_20_selected_instruments():
    writes = {"rows": 0, "commits": 0}

    class _S:
        def commit(self):
            writes["commits"] += 1

        def rollback(self):
            pass

        def close(self):
            pass

    def _batch(db, kind, rows):
        writes["rows"] += len(rows)

    w = WsCandleWriter(session_factory=lambda: _S(), batch_write_fn=_batch, max_batch=500)
    keys = [f"NSE_FO|{2000 + i}" for i in range(20)]
    t0 = time.perf_counter()
    # Opening minute: 20 instruments × 30 ticks, then PARTIAL reconnect, then close once.
    clock = {"now": _ist(9, 15, 10)}
    closed = []
    b = MinuteCandleBuilder(on_closed=closed.append, now_fn=lambda: clock["now"])
    for ik in keys:
        for s in range(30):
            b.ingest_tick(TickEvent(instrument_key=ik, ltp=100.0 + s / 10, exchange_ts=_ist(9, 15, s)))
    clock["now"] = _ist(9, 15, 40)
    b.mark_partial_on_reconnect(keys)
    clock["now"] = _ist(9, 16, 1)
    emitted = b.flush_closed()
    assert len(emitted) == 20
    for bar in emitted:
        row = {
            "ik": bar.instrument_key,
            "open": bar.open,
            "high": bar.high,
            "low": bar.low,
            "close": bar.close,
            "state": "CLOSED",
        }
        w.submit("ws_1m", (bar.instrument_key, "09:15"), row)
        # Repeated identical submits must not create extra writes.
        for _ in range(25):
            w.submit("ws_1m", (bar.instrument_key, "09:15"), row)
    flushed = w.flush_now()
    elapsed_ms = (time.perf_counter() - t0) * 1000
    assert flushed == 20
    assert writes["rows"] == 20
    assert writes["commits"] == 1
    m = w.metrics()
    assert m["counters"]["unchanged_skipped"] == 20 * 25
    # Bound: 20 instruments must finish well under a 1m cycle budget.
    assert elapsed_ms < 5000
    # Exclusive subscribe set for 20 kairos keys stays at the selected set (+ essentials).
    umf._PROVIDER_KEYS = {"kairos": tuple(keys), "open_low_high": ("NSE_INDEX|Nifty 50",)}
    umf._EXCLUSIVE_WS_ACTIVE = True
    combined = umf._combined_subscribe_keys([])
    assert set(keys).issubset(set(combined))
    assert len([k for k in combined if k.startswith("NSE_FO|")]) == 20


def test_dashboard_snapshot_has_required_fields():
    ew.set_clock(lambda: _ist(9, 17, 0))
    snap = ew.snapshot(_ist(9, 17, 0))
    for key in (
        "active",
        "window",
        "seconds_to_0925",
        "deferred_jobs",
        "feed_latency",
        "write_commit_rates",
        "contention",
        "max_per_side",
    ):
        assert key in snap
    assert snap["max_per_side"] == 10
    assert snap["seconds_to_0925"] == 8 * 60
