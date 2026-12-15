"""Staging lifecycle harness: freezegun clock + isolated multi-process advisory locks.

Does not touch production data. Lock tests require DATABASE_URL pointing at an
isolated Postgres (e.g. kairos_staging). Lifecycle tests use freezegun only.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import time
from datetime import date, datetime
from typing import Any, Dict, List, Optional
from unittest import mock

import pytest
import pytz

try:
    from freezegun import freeze_time
except ImportError:  # pragma: no cover
    freeze_time = None  # type: ignore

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
    S2_WAITING_FOR_CONFIRMATION_4,
)
from backend.services.kairos.engine import evaluate_stage2
from backend.services.kairos import scheduler as kr_sched

IST = pytz.timezone("Asia/Kolkata")
TD = date(2026, 12, 15)  # synthetic staging date (not rewriting 14-Dec prod)


def _ist(d: date, hh: int, mm: int, ss: int = 0) -> datetime:
    return IST.localize(datetime(d.year, d.month, d.day, hh, mm, ss))


def _bar(d: date, hh: int, mm: int, o: float, h: float, l: float, c: float, src: str = "rest_v3") -> Dict[str, Any]:
    return {
        "timestamp": _ist(d, hh, mm).isoformat(),
        "open": o,
        "high": h,
        "low": l,
        "close": c,
        "volume": 1000,
        "candle_source": src,
        "candle_complete": True,
    }


requires_freezegun = pytest.mark.skipif(freeze_time is None, reason="freezegun not installed")
requires_staging_pg = pytest.mark.skipif(
    not os.environ.get("KAIROS_STAGING_DATABASE_URL"),
    reason="Set KAIROS_STAGING_DATABASE_URL for isolated multi-worker lock tests",
)


@requires_freezegun
def test_lifecycle_c3_c4_freeze_milestones_with_clock():
    """Controlled Asia/Kolkata clock through 09:15 → 09:45 milestones (browser absent)."""
    d = TD
    bull = [
        _bar(d, 9, 15, 100, 101, 99.5, 100.8, "i1"),
        _bar(d, 9, 16, 100.9, 102, 100.7, 101.5, "i1"),
    ]
    bear = [
        _bar(d, 9, 15, 100, 100.5, 98.5, 99.0, "rest_v3"),
        _bar(d, 9, 16, 98.9, 99.2, 98.6, 98.8, "rest_v3"),
        _bar(d, 9, 17, 98.7, 98.9, 97.0, 97.5, "rest_v3"),
    ]
    drop_c3 = [_bar(d, 9, 15, 100, 100.5, 99.0, 99.2, "rest_v3")]  # red → fail bullish C3
    drop_c4 = [
        _bar(d, 9, 15, 100, 101, 99.5, 100.8, "rest_v3"),
        _bar(d, 9, 16, 100.9, 101.2, 100.5, 100.7, "rest_v3"),
        _bar(d, 9, 17, 100.6, 100.9, 100.2, 100.5, "rest_v3"),
    ]

    with freeze_time("2026-12-15 09:14:00+05:30", tz_offset=0):
        pre = evaluate_stage2(BIAS_BULLISH, bull[:1], session_date=d, now_ist=_ist(d, 9, 14))
        assert pre["confirmation_3"] == "WAITING"

    with freeze_time("2026-12-15 09:15:30+05:30"):
        forming = evaluate_stage2(BIAS_BULLISH, bull[:1], session_date=d, now_ist=_ist(d, 9, 15, 30))
        assert forming["confirmation_3"] == "WAITING"

    with freeze_time("2026-12-15 09:16:03+05:30"):
        c3 = evaluate_stage2(BIAS_BULLISH, bull[:1], session_date=d, now_ist=_ist(d, 9, 16, 3))
        assert c3["confirmation_3"] == "PASS"
        assert c3["stage2_state"] == S2_WAITING_FOR_CONFIRMATION_4

    with freeze_time("2026-12-15 09:17:03+05:30"):
        c4 = evaluate_stage2(BIAS_BULLISH, bull, session_date=d, now_ist=_ist(d, 9, 17, 3))
        assert c4["stage2_state"] == S2_CONFIRMED_BUY

    with freeze_time("2026-12-15 09:18:03+05:30"):
        bear_ok = evaluate_stage2(BIAS_BEARISH, bear, session_date=d, now_ist=_ist(d, 9, 18, 3))
        assert bear_ok["stage2_state"] == S2_CONFIRMED_SELL
        c3_fail = evaluate_stage2(BIAS_BULLISH, drop_c3, session_date=d, now_ist=_ist(d, 9, 18, 3))
        assert c3_fail["stage2_state"] == S2_DROPPED_CONFIRMATION_3
        c4_fail = evaluate_stage2(BIAS_BULLISH, drop_c4, session_date=d, now_ist=_ist(d, 9, 18, 3))
        assert c4_fail["stage2_state"] == S2_DROPPED_CONFIRMATION_4
        incomplete = evaluate_stage2(BIAS_BULLISH, [], session_date=d, now_ist=_ist(d, 9, 18, 3))
        assert incomplete["stage2_state"] == S2_DATA_INCOMPLETE

    # Late freeze recovery after 09:45 — no retrospective confirm
    with freeze_time("2026-12-15 15:32:00+05:30"):
        late = evaluate_stage2(
            BIAS_BULLISH,
            bull,
            session_date=d,
            now_ist=_ist(d, 9, 45),
            allow_new_confirmations=False,
            existing_state={"stage2_state": S2_WAITING_FOR_CONFIRMATION_4},
            evaluated_at=_ist(d, 15, 32),
        )
        assert late["stage2_state"] == S2_DATA_INCOMPLETE
        assert late.get("signal_at") is None


@requires_freezegun
def test_scheduler_tick_fires_under_frozen_clock_without_browser():
    calls: List[dict] = []

    def _cycle(**kwargs):
        calls.append({"at": datetime.now(IST).isoformat(), **kwargs})
        return {"ok": True, "status": "EVALUATED"}

    with freeze_time("2026-12-15 09:17:03+05:30"):
        with mock.patch("backend.services.market_holiday.should_skip_scheduled_market_jobs_ist", return_value=False):
            with mock.patch.object(kr_sched, "_within_session", return_value=True):
                with mock.patch("backend.services.kairos.service.run_1m_cycle", side_effect=_cycle):
                    kr_sched._job_1m_tick()
                    kr_sched._job_1m_tick()
    assert len(calls) == 2  # two ticks; browser never involved


def _lock_worker(url: str, lock_key: int, hold_sec: float, queue: Any, wid: int) -> None:
    """Child process: patch DATABASE_URL and contend for advisory lock."""
    os.environ["DATABASE_URL"] = url
    # Force backend.database to reconnect with new URL
    import importlib
    import backend.config as cfg
    importlib.reload(cfg)
    import backend.database as dbmod
    importlib.reload(dbmod)
    from backend.services.kairos import persistence as pers

    importlib.reload(pers)
    got = pers.try_advisory_lock(lock_key)
    queue.put({"worker": wid, "got": got, "pid": os.getpid()})
    if got:
        time.sleep(hold_sec)
        pers.advisory_unlock(lock_key)
        queue.put({"worker": wid, "released": True, "pid": os.getpid()})


@requires_staging_pg
def test_multi_process_advisory_lock_exclusive():
    url = os.environ["KAIROS_STAGING_DATABASE_URL"]
    ctx = mp.get_context("spawn")
    q: mp.Queue = ctx.Queue()
    p1 = ctx.Process(target=_lock_worker, args=(url, PG_LOCK_KAIROS_1M_CYCLE, 0.4, q, 1))
    p2 = ctx.Process(target=_lock_worker, args=(url, PG_LOCK_KAIROS_1M_CYCLE, 0.4, q, 2))
    p1.start()
    time.sleep(0.05)
    p2.start()
    p1.join(timeout=5)
    p2.join(timeout=5)
    events = []
    while not q.empty():
        events.append(q.get())
    got = [e for e in events if e.get("got") is True]
    denied = [e for e in events if e.get("got") is False]
    released = [e for e in events if e.get("released")]
    assert len(got) == 1, events
    assert len(denied) == 1, events
    assert len(released) == 1, events


@requires_staging_pg
def test_multi_process_lock_release_allows_second():
    url = os.environ["KAIROS_STAGING_DATABASE_URL"]
    ctx = mp.get_context("spawn")
    q: mp.Queue = ctx.Queue()
    p1 = ctx.Process(target=_lock_worker, args=(url, PG_LOCK_KAIROS_FREEZE, 0.2, q, 1))
    p1.start()
    p1.join(timeout=5)
    p2 = ctx.Process(target=_lock_worker, args=(url, PG_LOCK_KAIROS_FREEZE, 0.05, q, 2))
    p2.start()
    p2.join(timeout=5)
    events = []
    while not q.empty():
        events.append(q.get())
    got = [e for e in events if e.get("got") is True]
    assert len(got) == 2, events
