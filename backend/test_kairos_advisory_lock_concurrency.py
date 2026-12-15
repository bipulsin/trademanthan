"""KAIROS session advisory locks under concurrency (isolated local Postgres only).

Regression for the pooled-connection lock leak: ``try_advisory_lock`` used to COMMIT and
return the lock-holding connection to the app pool, so ``advisory_unlock`` ran on another
backend (silent no-op) and any request that later drew the holder connection re-entered
the lock. Covers the 1m cycle, Stage 2 freeze (scheduler / watchdog / live / cycle cutoff),
active-trade monitoring and the Morning Setup upload replace path.
"""

from __future__ import annotations

import threading
import time
from contextlib import ExitStack
from typing import Any, Dict, List
from unittest import mock

import pytest

from backend.services.kairos import persistence as pers
from backend.services.kairos import service as svc
from backend.services.kairos.config import (
    PG_LOCK_KAIROS_1M_CYCLE,
    PG_LOCK_KAIROS_FREEZE,
    UPLOAD_OUTCOME_REPLACED,
)
from backend.test_kairos_upload_remediation import (  # noqa: F401 - `pg` is a fixture
    CSV_A,
    CSV_B,
    STAGING_URL,
    TD,
    _ist,
    _persist,
    _service_mocks,
    pg,
    requires_staging_pg,
)

pytestmark = requires_staging_pg

LOCKS = (PG_LOCK_KAIROS_1M_CYCLE, PG_LOCK_KAIROS_FREEZE)


@pytest.fixture
def observer():
    """Separate backend (another 'worker') that inspects / contends for the locks."""
    from sqlalchemy import create_engine
    from sqlalchemy.pool import NullPool

    eng = create_engine(STAGING_URL, poolclass=NullPool, isolation_level="AUTOCOMMIT")
    yield eng
    eng.dispose()


@pytest.fixture(autouse=True)
def _no_leftover_locks():
    saved = {name: dict(getattr(svc, name)) for name in ("_last_cycle", "_last_freeze_attempt")}
    yield
    for k in LOCKS:
        pers.advisory_unlock(k)
    for name, val in saved.items():
        getattr(svc, name).clear()
        getattr(svc, name).update(val)


def _server_holders(observer, key: int) -> List[int]:
    from sqlalchemy import text

    with observer.connect() as c:
        return [
            int(r[0])
            for r in c.execute(
                text(
                    "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted "
                    "AND classid = 0 AND objid = :k AND objsubid = 1"
                ),
                {"k": key},
            )
        ]


def _other_worker_try(observer, key: int) -> bool:
    """Try + immediately release from a different backend (models a second app worker)."""
    from sqlalchemy import text

    with observer.connect() as c:
        got = bool(c.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": key}).scalar())
        if got:
            c.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": key})
        return got


def _warm_pool(pg, n: int = 6) -> None:
    """Leave several idle connections in the app pool so FIFO checkout rotates backends."""
    from sqlalchemy import text

    conns = [pg.engine.connect() for _ in range(n)]
    for c in conns:
        c.execute(text("SELECT 1"))
    for c in conns:
        c.close()


# ---------------------------------------------------------------------------
# Lock primitive
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("key", LOCKS)
def test_unlock_really_releases_on_server(pg, observer, key):
    _warm_pool(pg)
    assert pers.try_advisory_lock(key)
    assert len(_server_holders(observer, key)) == 1
    pers.advisory_unlock(key)
    assert _server_holders(observer, key) == []
    assert _other_worker_try(observer, key) is True


@pytest.mark.parametrize("key", LOCKS)
def test_held_lock_cannot_be_reentered_through_the_app_pool(pg, key):
    """While held, any other in-process request (pooled connection) must see the lock as taken."""
    from sqlalchemy import text

    _warm_pool(pg, 1)
    assert pers.try_advisory_lock(key)
    try:
        for _ in range(4):
            s = pg.SL()
            try:
                assert s.execute(text("SELECT pg_try_advisory_xact_lock(:k)"), {"k": key}).scalar() is False
            finally:
                s.rollback()
                s.close()
    finally:
        pers.advisory_unlock(key)


def test_repeated_cycles_always_reacquire_and_never_leak(pg, observer):
    _warm_pool(pg)
    results = []
    for _ in range(20):
        ok = pers.try_advisory_lock(PG_LOCK_KAIROS_1M_CYCLE)
        results.append(ok)
        if ok:
            pers.advisory_unlock(PG_LOCK_KAIROS_1M_CYCLE)
    assert results == [True] * 20
    assert _server_holders(observer, PG_LOCK_KAIROS_1M_CYCLE) == []


def test_other_worker_excluded_while_held_and_admitted_after_unlock(pg, observer):
    _warm_pool(pg)
    for _ in range(5):
        assert pers.try_advisory_lock(PG_LOCK_KAIROS_1M_CYCLE)
        assert _other_worker_try(observer, PG_LOCK_KAIROS_1M_CYCLE) is False
        pers.advisory_unlock(PG_LOCK_KAIROS_1M_CYCLE)
        assert _other_worker_try(observer, PG_LOCK_KAIROS_1M_CYCLE) is True


def test_in_process_threads_get_exactly_one_holder(pg, observer):
    n = 8
    barrier = threading.Barrier(n)
    got: List[bool] = []
    release = threading.Event()

    def worker():
        barrier.wait(5)
        ok = pers.try_advisory_lock(PG_LOCK_KAIROS_1M_CYCLE)
        got.append(ok)
        if ok:
            release.wait(5)
            pers.advisory_unlock(PG_LOCK_KAIROS_1M_CYCLE)

    threads = [threading.Thread(target=worker) for _ in range(n)]
    for t in threads:
        t.start()
    deadline = time.time() + 5
    while len(got) < n and time.time() < deadline:
        time.sleep(0.01)
    assert sorted(got) == [False] * (n - 1) + [True]
    assert _other_worker_try(observer, PG_LOCK_KAIROS_1M_CYCLE) is False
    release.set()
    for t in threads:
        t.join(5)
    assert _server_holders(observer, PG_LOCK_KAIROS_1M_CYCLE) == []


def test_nested_cycle_then_freeze_locks_do_not_block_or_leak(pg, observer):
    assert pers.try_advisory_lock(PG_LOCK_KAIROS_1M_CYCLE)
    t0 = time.monotonic()
    assert pers.try_advisory_lock(PG_LOCK_KAIROS_FREEZE)
    assert pers.try_advisory_lock(PG_LOCK_KAIROS_FREEZE) is False  # same-process re-entry refused
    assert time.monotonic() - t0 < 2
    pers.advisory_unlock(PG_LOCK_KAIROS_FREEZE)
    pers.advisory_unlock(PG_LOCK_KAIROS_1M_CYCLE)
    assert _server_holders(observer, PG_LOCK_KAIROS_FREEZE) == []
    assert _server_holders(observer, PG_LOCK_KAIROS_1M_CYCLE) == []


def test_lock_survives_dead_backend_and_unlock_does_not_raise(pg, observer):
    """If the holder backend dies mid-hold, Postgres drops the lock; unlock must not raise."""
    from sqlalchemy import text

    assert pers.try_advisory_lock(PG_LOCK_KAIROS_FREEZE)
    (pid,) = _server_holders(observer, PG_LOCK_KAIROS_FREEZE)
    with observer.connect() as c:
        c.execute(text("SELECT pg_terminate_backend(:p)"), {"p": pid})
    time.sleep(0.2)
    pers.advisory_unlock(PG_LOCK_KAIROS_FREEZE)
    assert pers.try_advisory_lock(PG_LOCK_KAIROS_FREEZE)
    pers.advisory_unlock(PG_LOCK_KAIROS_FREEZE)
    assert _server_holders(observer, PG_LOCK_KAIROS_FREEZE) == []


def test_lock_connections_do_not_consume_app_pool(pg):
    _warm_pool(pg, 2)
    before = pg.engine.pool.checkedout()
    assert pers.try_advisory_lock(PG_LOCK_KAIROS_1M_CYCLE)
    assert pers.try_advisory_lock(PG_LOCK_KAIROS_FREEZE)
    try:
        assert pg.engine.pool.checkedout() == before
    finally:
        pers.advisory_unlock(PG_LOCK_KAIROS_FREEZE)
        pers.advisory_unlock(PG_LOCK_KAIROS_1M_CYCLE)


# ---------------------------------------------------------------------------
# Service paths: 1m cycle, active-trade monitor, freeze (scheduler / watchdog / live / cutoff)
# ---------------------------------------------------------------------------


def _seed_upload() -> None:
    with ExitStack() as st:
        for p in _service_mocks(_ist(8, 55)):
            st.enter_context(p)
        svc.process_csv_upload(raw_bytes=CSV_A, filename="a.csv", trade_date=TD, request_id="seed")


def _cycle_patches(counter: Dict[str, int], *, hold: float = 0.0):
    def _count(name):
        def fn(*a, **k):
            counter[name] = counter.get(name, 0) + 1
            if hold:
                time.sleep(hold)
            if name == "eval":
                return {"evaluated": 0, "events_recorded": 0, "transitions": []}
            if name == "replenish":
                return {"promoted": 0}
            return {"active_trades": 0, "updated": 0, "breached": 0}

        return fn

    return [
        mock.patch.object(svc, "_evaluate_and_persist_selected", side_effect=_count("eval")),
        mock.patch.object(svc, "replenish_stage2_slots", side_effect=_count("replenish")),
        mock.patch.object(svc, "run_active_trades_1m_update", side_effect=_count("trades")),
        mock.patch.object(svc, "arm_kairos_ws", return_value={"ok": True}),
    ]


def test_sequential_1m_cycles_are_never_skipped(pg, observer):
    _seed_upload()
    _warm_pool(pg)
    counter: Dict[str, int] = {}
    with ExitStack() as st:
        for p in _cycle_patches(counter):
            st.enter_context(p)
        statuses = [
            svc.run_1m_cycle(trade_date=TD, now_ist=_ist(9, 16 + i, 3), allow_rest_fallback=False).get("status")
            for i in range(12)
        ]
    assert statuses == ["EVALUATED"] * 12, statuses
    assert counter["eval"] == 12 and counter["trades"] == 12
    assert _server_holders(observer, PG_LOCK_KAIROS_1M_CYCLE) == []


def test_concurrent_1m_cycles_run_exactly_once(pg, observer):
    """Scheduler tick + manual /refresh racing: one evaluates, the rest skip — no duplicate eval."""
    _seed_upload()
    counter: Dict[str, int] = {}
    n = 5
    barrier = threading.Barrier(n)
    out: List[Dict[str, Any]] = []
    with ExitStack() as st:
        for p in _cycle_patches(counter, hold=0.4):
            st.enter_context(p)

        def worker():
            barrier.wait(5)
            out.append(svc.run_1m_cycle(trade_date=TD, now_ist=_ist(9, 20, 3), allow_rest_fallback=False))

        threads = [threading.Thread(target=worker) for _ in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
    ran = [o for o in out if not o.get("skipped")]
    assert len(out) == n and len(ran) == 1, out
    assert counter["eval"] == 1 and counter["trades"] == 1
    assert _server_holders(observer, PG_LOCK_KAIROS_1M_CYCLE) == []


def test_cycle_excluded_while_other_worker_runs_cycle(pg, observer):
    from sqlalchemy import text

    _seed_upload()
    counter: Dict[str, int] = {}
    with ExitStack() as st:
        for p in _cycle_patches(counter):
            st.enter_context(p)
        with observer.connect() as other:
            assert other.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": PG_LOCK_KAIROS_1M_CYCLE}).scalar()
            res = svc.run_1m_cycle(trade_date=TD, now_ist=_ist(9, 21, 3), allow_rest_fallback=False)
            assert res.get("skipped") and "another worker" in res["reason"]
            other.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": PG_LOCK_KAIROS_1M_CYCLE})
        res2 = svc.run_1m_cycle(trade_date=TD, now_ist=_ist(9, 22, 3), allow_rest_fallback=False)
    assert res2.get("status") == "EVALUATED"
    assert counter.get("eval") == 1


def test_concurrent_freeze_triggers_freeze_exactly_once(pg, observer):
    """09:45 scheduler, watchdog, /live watchdog and cycle cutoff racing on a late freeze."""
    _seed_upload()
    n = 6
    barrier = threading.Barrier(n)
    out: List[Dict[str, Any]] = []
    errors: List[BaseException] = []
    triggers = ["scheduled", "watchdog", "watchdog_live", "cycle_cutoff", "watchdog", "watchdog_live"]
    real_persist = pers.persist_stage2_freeze
    persist_calls: List[str] = []

    def slow_persist(*a, **k):
        persist_calls.append(k.get("freeze_trigger"))
        time.sleep(0.3)
        return real_persist(*a, **k)

    with ExitStack() as st:
        st.enter_context(mock.patch.object(svc, "persist_stage2_freeze", side_effect=slow_persist))
        st.enter_context(mock.patch.object(svc, "arm_kairos_ws", return_value={"ok": True}))

        def worker(trig):
            try:
                barrier.wait(5)
                out.append(
                    svc.freeze_stage2_session(
                        trade_date=TD, now_ist=_ist(9, 50), allow_rest_fallback=False, freeze_trigger=trig
                    )
                )
            except BaseException as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(t,)) for t in triggers]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
    assert not errors, errors
    assert len(persist_calls) == 1, persist_calls
    froze = [o for o in out if o.get("already_frozen") is False]
    assert len(froze) == 1
    sess = pg.q("SELECT frozen, frozen_at, freeze_trigger FROM kairos_stage2_sessions WHERE trade_date=:td", td=TD)
    assert len(sess) == 1 and sess[0]["frozen"] is True
    assert sess[0]["freeze_trigger"] == persist_calls[0]
    assert _server_holders(observer, PG_LOCK_KAIROS_FREEZE) == []
    # Lock is genuinely free afterwards: later callers see the frozen session, not "running".
    again = svc.freeze_stage2_session(trade_date=TD, now_ist=_ist(9, 51), allow_rest_fallback=False)
    assert again.get("already_frozen") is True and not again.get("skipped")


def test_cycle_at_cutoff_nests_freeze_and_releases_both(pg, observer):
    _seed_upload()
    counter: Dict[str, int] = {}
    with ExitStack() as st:
        for p in _cycle_patches(counter):
            st.enter_context(p)
        res = svc.run_1m_cycle(trade_date=TD, now_ist=_ist(9, 45, 3), allow_rest_fallback=False)
        assert res.get("status") == "FREEZE" and res.get("just_froze") is True
        # Frozen afterwards: every later tick still runs active-trade monitoring.
        later = [
            svc.run_1m_cycle(trade_date=TD, now_ist=_ist(10, i, 3), allow_rest_fallback=False).get("status")
            for i in range(5)
        ]
    assert later == ["FROZEN_TRADE_MONITOR"] * 5
    assert counter["trades"] == 6
    for k in LOCKS:
        assert _server_holders(observer, k) == []


def test_upload_replace_not_falsely_refused_after_cycles_ran(pg, observer):
    """Leaked cycle locks made pre-09:15 replacements 409 STAGE2_CYCLE_RUNNING at random."""
    _persist(CSV_A)
    _warm_pool(pg)
    for _ in range(6):
        assert pers.try_advisory_lock(PG_LOCK_KAIROS_1M_CYCLE)
        pers.advisory_unlock(PG_LOCK_KAIROS_1M_CYCLE)
    assert _server_holders(observer, PG_LOCK_KAIROS_1M_CYCLE) == []
    for csv in (CSV_B, CSV_A, CSV_B):
        assert _persist(csv, window=True)["outcome"] == UPLOAD_OUTCOME_REPLACED


@pytest.mark.parametrize("key", LOCKS)
def test_upload_replace_refused_while_cycle_or_freeze_running_in_process(pg, key):
    from backend.services.kairos.persistence import KairosUploadConflict

    _persist(CSV_A)
    _warm_pool(pg)
    before = pg.q("SELECT id, superseded FROM kairos_uploads ORDER BY id")
    assert pers.try_advisory_lock(key)
    try:
        for _ in range(3):
            with pytest.raises(KairosUploadConflict) as ei:
                _persist(CSV_B, window=True)
            assert ei.value.code == "STAGE2_CYCLE_RUNNING"
    finally:
        pers.advisory_unlock(key)
    assert pg.q("SELECT id, superseded FROM kairos_uploads ORDER BY id") == before
