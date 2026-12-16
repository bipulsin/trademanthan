"""KAIROS Morning Setup upload remediation (15-Dec-2026 incident).

Part A (always runs, no DB): upload handler is sync / non-blocking, upload never runs
WS arm / Stage 2 cycle / live payload inline, structured HTTP outcomes, WS retry.

Part B (KAIROS_STAGING_DATABASE_URL, isolated local Postgres only): idempotency by CSV
hash, 409 conflicts, Stage 2 protection, concurrent duplicates, advisory locks,
end-to-end upload → WS arm with persisted FUT keys.
"""

from __future__ import annotations

import asyncio
import inspect
import os
import threading
import time
from datetime import date, datetime
from types import SimpleNamespace
from typing import Any, Dict, List
from unittest import mock

import pytest
import pytz

from backend.services.kairos import persistence as pers
from backend.services.kairos import service as svc
from backend.services.kairos.config import (
    PG_LOCK_KAIROS_1M_CYCLE,
    PG_LOCK_KAIROS_UPLOAD_NS,
    UPLOAD_OUTCOME_CREATED,
    UPLOAD_OUTCOME_IDEMPOTENT,
    UPLOAD_OUTCOME_REPLACED,
)
from backend.services.kairos.csv_processor import parse_preopen_csv
from backend.services.kairos.ops_log import redact
from backend.services.kairos.persistence import KairosUploadConflict

IST = pytz.timezone("Asia/Kolkata")
TD = date(2026, 12, 16)  # synthetic staging date — never a production date rewrite

_HDR = "SYMBOL,PREV. CLOSE,BEST BID QTY,BEST ASK QTY,%CHANGE\n"


def _csv(rows: List[tuple]) -> bytes:
    return (_HDR + "".join(f"{s},{p},{b},{a},{c}\n" for s, p, b, a, c in rows)).encode()


CSV_A = _csv(
    [(f"BULL{i}", 100 + i, 60000 - i * 1000, 1000, 1.5) for i in range(1, 9)]
    + [(f"BEAR{i}", 200 + i, 1000, 70000 - i * 1000, -1.2) for i in range(1, 8)]
    + [("NEUT1", 50, 500, 600, 0.1)]
)
CSV_B = _csv(
    [(f"BULL{i}", 100 + i, 90000 - i * 1000, 1000, 2.5) for i in range(1, 6)]
    + [(f"BEAR{i}", 200 + i, 1000, 80000 - i * 1000, -2.2) for i in range(1, 6)]
)


def _ist(hh: int, mm: int, ss: int = 0, d: date = TD) -> datetime:
    return IST.localize(datetime(d.year, d.month, d.day, hh, mm, ss))


_WS_DEFAULT = dict(svc._last_ws_arm)


@pytest.fixture(autouse=True)
def _reset_ws_state():
    svc._last_ws_arm.clear()
    svc._last_ws_arm.update(_WS_DEFAULT)
    if svc._ws_arm_lock.locked():  # pragma: no cover - defensive
        svc._ws_arm_lock.release()
    yield
    svc._last_ws_arm.clear()
    svc._last_ws_arm.update(_WS_DEFAULT)


def _make_app():
    from fastapi import FastAPI

    import backend.routers.kairos as kr

    app = FastAPI()
    app.include_router(kr.router, prefix="/api")
    app.dependency_overrides[kr._auth_user] = lambda: SimpleNamespace(id=7)

    @app.get("/ping")
    async def ping():
        return {"ok": True}

    @app.get("/blocking-async-demo")
    async def blocking_demo():
        time.sleep(1.0)  # deliberately wrong: proves the latency probe detects loop blocking
        return {"ok": True}

    return app


def _fake_result(outcome: str = UPLOAD_OUTCOME_CREATED, rid: str = "rid") -> Dict[str, Any]:
    return svc._upload_result(
        outcome=outcome,
        td=TD,
        sha="a" * 64,
        request_id=rid,
        upload={"id": 11, "total_rows": 16, "bullish_count": 8, "bearish_count": 7, "csv_sha256": "a" * 64},
        session={"selected_bullish_count": 6, "selected_bearish_count": 6, "frozen": False},
        timings={"total": 5},
    )


# ---------------------------------------------------------------------------
# Part A — architecture / HTTP contract (no DB)
# ---------------------------------------------------------------------------

def test_upload_handler_is_sync_not_event_loop_coroutine():
    import backend.routers.kairos as kr

    assert not inspect.iscoroutinefunction(kr.upload_morning_csv)
    assert not inspect.iscoroutinefunction(kr.arm_ws)


def test_upload_does_not_block_event_loop_for_other_requests():
    import httpx

    app = _make_app()

    def slow_process(**kwargs):
        time.sleep(1.2)
        return _fake_result(rid=kwargs.get("request_id"))

    async def race(slow_request):
        """Return (slow request done at, /ping done at) in seconds from start."""
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            t0 = time.perf_counter()

            async def slow():
                r = await slow_request(client)
                assert r.status_code == 200, r.text
                return time.perf_counter() - t0

            async def probe():
                await asyncio.sleep(0.15)
                r = await client.get("/ping")
                assert r.status_code == 200
                return time.perf_counter() - t0

            return await asyncio.gather(slow(), probe())

    with mock.patch.object(svc, "process_csv_upload", side_effect=slow_process), mock.patch.object(
        svc, "arm_kairos_ws_tracked", return_value={"ok": True}
    ):
        upload_done, ping_done = asyncio.run(
            race(lambda c: c.post("/api/kairos/upload", files={"file": ("a.csv", CSV_A, "text/csv")}))
        )
    assert upload_done >= 1.2
    assert ping_done < 0.6, f"event loop blocked during upload (ping at {ping_done:.2f}s)"

    # Methodology check: an async handler doing blocking work DOES stall the probe.
    _, ctrl_ping = asyncio.run(race(lambda c: c.get("/blocking-async-demo")))
    assert ctrl_ping >= 0.9


def test_process_csv_upload_never_runs_ws_cycle_or_live_payload_inline():
    boom = AssertionError("must not be called from upload path")
    calls: Dict[str, Any] = {}

    def fake_persist(**kw):
        calls["persist"] = kw
        return {
            "outcome": UPLOAD_OUTCOME_CREATED,
            "upload": {"id": 1, "total_rows": len(kw["rows"]), "bullish_count": 8, "bearish_count": 7},
            "session": {"selected_bullish_count": kw["selected_bullish"], "selected_bearish_count": kw["selected_bearish"]},
            "replaced_upload_id": None,
        }

    with mock.patch.object(svc, "ensure_tables"), mock.patch.object(
        svc, "inspect_stage1_upload_state",
        return_value={"active_upload": None, "stage1_rows": 0, "evidence": {"events": 0}},
    ), mock.patch.object(svc, "resolve_equity_keys", return_value={}), mock.patch.object(
        svc, "sector_badges_for_symbols", return_value={}
    ), mock.patch.object(svc, "resolve_futures_contracts", return_value={}), mock.patch.object(
        svc, "persist_stage1_upload", side_effect=fake_persist
    ), mock.patch.object(svc, "run_1m_cycle", side_effect=boom), mock.patch.object(
        svc, "arm_kairos_ws", side_effect=boom
    ), mock.patch.object(svc, "get_live_payload", side_effect=boom), mock.patch.object(
        svc, "_now_ist", return_value=_ist(9, 20)
    ):
        res = svc.process_csv_upload(raw_bytes=CSV_A, filename="a.csv", trade_date=TD, request_id="r1")

    assert res["ok"] and res["outcome"] == UPLOAD_OUTCOME_CREATED
    assert res["status"] == {
        "csv": "PARSED", "stage1": "COMPLETE", "session": "PERSISTED", "ws": None, "mode": res["status"]["mode"]
    }
    assert res["status"]["mode"] == "OBSERVATION"
    assert res["csv_sha256"] == svc.csv_content_sha256(CSV_A)
    assert calls["persist"]["selected_bullish"] == 8 and calls["persist"]["selected_bearish"] == 7
    # Stage 1 rows passed to persistence equal the unmodified Stage 1 parser output.
    expect = {(r["symbol"], r["bias"]) for r in parse_preopen_csv(CSV_A)}
    assert {(r["symbol"], r["bias"]) for r in calls["persist"]["rows"]} == expect
    assert "bullish" not in res and "upload_result" not in res  # no live payload bundled


def test_upload_http_success_queues_ws_arm_after_response_and_reports_pending():
    from fastapi.testclient import TestClient

    armed: List[dict] = []

    def fake_tracked(**kw):
        armed.append(kw)
        return {"ok": True, "status": "OK"}

    with mock.patch.object(svc, "process_csv_upload", side_effect=lambda **kw: _fake_result(rid=kw["request_id"])), \
            mock.patch.object(svc, "arm_kairos_ws_tracked", side_effect=fake_tracked):
        r = TestClient(_make_app()).post("/api/kairos/upload", files={"file": ("a.csv", CSV_A, "text/csv")})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["status"]["csv"] == "PARSED"
    assert body["status"]["stage1"] == "COMPLETE"
    assert body["status"]["session"] == "PERSISTED"
    assert body["status"]["ws"] == "PENDING"
    assert body["status"]["mode"] == "OBSERVATION"
    assert len(armed) == 1 and armed[0]["source"] == "upload"


def test_ws_arm_failure_never_fails_upload_and_is_observable():
    from fastapi.testclient import TestClient

    with mock.patch.object(svc, "process_csv_upload", side_effect=lambda **kw: _fake_result(rid=kw["request_id"])), \
            mock.patch.object(svc, "arm_kairos_ws", side_effect=RuntimeError("upstox authorize failed token=abc123secret")):
        r = TestClient(_make_app()).post(
            "/api/kairos/upload", files={"file": ("a.csv", CSV_A, "text/csv")}, data={"trade_date": TD.isoformat()}
        )
    assert r.status_code == 200, r.text
    assert r.json()["status"]["stage1"] == "COMPLETE"
    st = svc.get_ws_arm_state(TD, ws_diag={"thread_alive": False})
    assert st["status"] == "FAILED"
    assert "abc123secret" not in (st["error"] or "")
    assert st["connection"] == "DISCONNECTED"


def test_idempotent_upload_with_ws_ok_does_not_rearm():
    from fastapi.testclient import TestClient

    svc._last_ws_arm.update({"status": "OK", "trade_date": TD.isoformat(), "ok": True})
    tracked = mock.MagicMock()
    with mock.patch.object(svc, "process_csv_upload",
                           side_effect=lambda **kw: _fake_result(UPLOAD_OUTCOME_IDEMPOTENT, kw["request_id"])), \
            mock.patch.object(svc, "arm_kairos_ws_tracked", tracked):
        r = TestClient(_make_app()).post(
            "/api/kairos/upload", files={"file": ("a.csv", CSV_A, "text/csv")}, data={"trade_date": TD.isoformat()}
        )
    assert r.status_code == 200
    assert r.json()["idempotent"] is True
    assert r.json()["status"]["ws"] == "OK"
    tracked.assert_not_called()


def test_idempotent_upload_with_ws_failed_rearms():
    from fastapi.testclient import TestClient

    svc._last_ws_arm.update({"status": "FAILED", "trade_date": TD.isoformat(), "ok": False})
    tracked = mock.MagicMock(return_value={"ok": True})
    with mock.patch.object(svc, "process_csv_upload",
                           side_effect=lambda **kw: _fake_result(UPLOAD_OUTCOME_IDEMPOTENT, kw["request_id"])), \
            mock.patch.object(svc, "arm_kairos_ws_tracked", tracked):
        r = TestClient(_make_app()).post(
            "/api/kairos/upload", files={"file": ("a.csv", CSV_A, "text/csv")}, data={"trade_date": TD.isoformat()}
        )
    assert r.json()["status"]["ws"] == "PENDING"
    tracked.assert_called_once()


def test_csv_invalid_is_400_with_code_and_nothing_persisted():
    from fastapi.testclient import TestClient

    persist = mock.MagicMock()
    with mock.patch.object(svc, "persist_stage1_upload", persist), mock.patch.object(svc, "ensure_tables"):
        r = TestClient(_make_app()).post(
            "/api/kairos/upload", files={"file": ("bad.csv", b"FOO,BAR\n1,2\n", "text/csv")}
        )
    assert r.status_code == 400
    d = r.json()["detail"]
    assert d["code"] == "CSV_INVALID" and "Missing required CSV column" in d["message"]
    assert d["status"]["csv"] == "INVALID" and d["request_id"]
    persist.assert_not_called()


def test_csv_too_large_is_413():
    from fastapi.testclient import TestClient

    with mock.patch("backend.services.kairos.config.MAX_UPLOAD_BYTES", 32):
        r = TestClient(_make_app()).post("/api/kairos/upload", files={"file": ("a.csv", CSV_A, "text/csv")})
    assert r.status_code == 413
    assert r.json()["detail"]["code"] == "CSV_TOO_LARGE"


def test_conflict_is_409_with_existing_upload_and_evidence():
    from fastapi.testclient import TestClient

    exc = KairosUploadConflict(
        "STAGE2_STARTED", "Stage 2 has already started", existing_upload={"id": 5}, evidence={"events": 3}
    )
    with mock.patch.object(svc, "process_csv_upload", side_effect=exc):
        r = TestClient(_make_app()).post("/api/kairos/upload", files={"file": ("a.csv", CSV_B, "text/csv")})
    assert r.status_code == 409
    d = r.json()["detail"]
    assert d["code"] == "STAGE2_STARTED"
    assert d["existing_upload"] == {"id": 5}
    assert d["stage2_evidence"] == {"events": 3}
    assert d["status"]["stage1"] == "EXISTING_KEPT"


def test_server_error_after_persist_returns_success_not_generic_failure():
    from fastapi.testclient import TestClient

    persisted = {"id": 9, "csv_sha256": "b" * 64, "total_rows": 16, "bullish_count": 8, "bearish_count": 7}
    with mock.patch.object(svc, "process_csv_upload", side_effect=RuntimeError("late failure")), \
            mock.patch.object(svc, "find_persisted_upload", return_value=persisted), \
            mock.patch.object(svc, "get_stage2_session", return_value={"selected_bullish_count": 6}), \
            mock.patch.object(svc, "arm_kairos_ws_tracked", return_value={"ok": True}):
        r = TestClient(_make_app()).post("/api/kairos/upload", files={"file": ("a.csv", CSV_A, "text/csv")})
    assert r.status_code == 200
    body = r.json()
    assert body["status"]["stage1"] == "COMPLETE" and body["upload_id"] == 9
    assert "warning" in body


def test_server_error_before_persist_is_500_and_safe_to_retry():
    from fastapi.testclient import TestClient

    with mock.patch.object(svc, "process_csv_upload", side_effect=RuntimeError("db down")), \
            mock.patch.object(svc, "find_persisted_upload", return_value=None):
        r = TestClient(_make_app(), raise_server_exceptions=False).post(
            "/api/kairos/upload", files={"file": ("a.csv", CSV_A, "text/csv")}
        )
    assert r.status_code == 500
    d = r.json()["detail"]
    assert d["code"] == "UPLOAD_FAILED" and d["status"]["stage1"] == "NOT_SAVED"
    assert "safe to upload the same CSV again" in d["message"]


def test_arm_ws_endpoint_success_failure_and_in_progress():
    from fastapi.testclient import TestClient

    client = TestClient(_make_app())
    ok_info = {"ok": True, "status": "OK", "keys": 12, "trade_date": TD.isoformat(), "total_subscribed": 40}
    with mock.patch.object(svc, "arm_kairos_ws", return_value=ok_info):
        r = client.post(f"/api/kairos/arm-ws?trade_date={TD.isoformat()}")
    assert r.status_code == 200 and r.json()["keys"] == 12 and r.json()["source"] == "manual_retry"
    assert "state" in r.json()

    with mock.patch.object(svc, "arm_kairos_ws", side_effect=RuntimeError("ws disabled")):
        r = client.post(f"/api/kairos/arm-ws?trade_date={TD.isoformat()}")
    assert r.status_code == 503 and r.json()["detail"]["code"] == "WS_ARM_FAILED"

    svc._ws_arm_lock.acquire()
    try:
        r = client.post(f"/api/kairos/arm-ws?trade_date={TD.isoformat()}")
    finally:
        svc._ws_arm_lock.release()
    assert r.status_code == 409 and r.json()["detail"]["code"] == "WS_ARM_IN_PROGRESS"


def test_tracked_ws_arm_never_overlaps():
    started = threading.Event()
    release = threading.Event()
    calls: List[int] = []

    def slow_arm(**kw):
        calls.append(1)
        started.set()
        release.wait(2)
        return {"ok": True, "status": "OK", "keys": 3, "trade_date": TD.isoformat()}

    with mock.patch.object(svc, "arm_kairos_ws", side_effect=slow_arm):
        t = threading.Thread(target=svc.arm_kairos_ws_tracked, kwargs={"trade_date": TD, "source": "a"})
        t.start()
        assert started.wait(2)
        second = svc.arm_kairos_ws_tracked(trade_date=TD, source="b")
        release.set()
        t.join(2)
    assert second["status"] == "IN_PROGRESS" and second["skipped"] is True
    assert len(calls) == 1


def test_scheduler_0914_arm_is_tracked_and_never_raises():
    from backend.services.kairos import scheduler as ksched

    with mock.patch.object(ksched, "should_skip_scheduled_market_jobs_ist", return_value=False), \
         mock.patch.object(svc, "sync_active_trades_cache"), \
         mock.patch.object(svc, "arm_kairos_ws", side_effect=RuntimeError("feed down")):
        ksched._job_arm_0914()
    state = svc.get_ws_arm_state(svc._today_ist())
    assert state["status"] == "FAILED"
    assert state["last_arm_source"] == "scheduler_0914"
    assert "feed down" in (state["error"] or "")


def test_arm_uses_persisted_fut_keys_without_reselecting_or_duplicates():
    selected = [
        {"symbol": "AAA", "bias": "BULLISH", "fut_instrument_key": "NSE_FO|111", "stage2_state": "PREOPEN_QUALIFIED", "stage2_active": True},
        {"symbol": "BBB", "bias": "BEARISH", "fut_instrument_key": "NSE_FO:222", "stage2_state": "CONFIRMED_SELL", "stage2_active": True},
        {"symbol": "CCC", "bias": "BULLISH", "fut_instrument_key": "NSE_FO|333", "stage2_state": "DROPPED_CONFIRMATION_3", "stage2_active": False},
    ]
    captured: List[List[str]] = []

    def fake_set(name, keys, lock_sec=0.0):
        captured.append(list(keys))
        return {"ok": True, "total_subscribed": len(keys), "priority_lock": False}

    resolver = mock.MagicMock(side_effect=AssertionError("must reuse persisted FUT keys"))
    with mock.patch.object(svc, "ensure_tables"), \
            mock.patch.object(svc, "ensure_stage2_selection", return_value=(selected, {"frozen": False})), \
            mock.patch.object(svc, "list_kairos_trades", return_value=[{"fut_instrument_key": "NSE_FO|111"}]), \
            mock.patch.object(svc, "resolve_futures_contracts", resolver), \
            mock.patch("backend.services.upstox_market_feed.set_priority_feed_provider_keys", side_effect=fake_set):
        a = svc.arm_kairos_ws_tracked(trade_date=TD, source="t1")
        b = svc.arm_kairos_ws_tracked(trade_date=TD, source="t2")
    assert a["ok"] and b["ok"]
    assert captured[0] == captured[1] == ["NSE_FO|111", "NSE_FO|222"]
    st = svc.get_ws_arm_state(TD, ws_diag={"thread_alive": True, "provider_keys": {"kairos": 2}, "universe_keys": 50})
    assert st["status"] == "OK" and st["kairos_keys"] == 2 and st["connection"] == "CONNECTED"
    assert st["last_arm_at"] and st["attempts"] == 2 and st["total_subscribed"] == 50


def test_ws_state_for_other_day_reads_not_armed():
    svc._last_ws_arm.update({"status": "OK", "trade_date": "2026-12-15"})
    assert svc.get_ws_arm_state(TD, ws_diag={})["status"] == "NOT_ARMED"


def test_replace_window_only_pre_market_same_day():
    assert svc.upload_replace_window_open(TD, _ist(8, 59)) is True
    assert svc.upload_replace_window_open(TD, _ist(9, 14, 59)) is True
    assert svc.upload_replace_window_open(TD, _ist(9, 15)) is False
    assert svc.upload_replace_window_open(TD, _ist(12, 0)) is False
    assert svc.upload_replace_window_open(date(2026, 12, 15), _ist(8, 0)) is False  # past day locked


def test_redaction_strips_tokens():
    s = redact("Authorization: Bearer abc.def.ghi access_token=XYZ123 password: hunter2")
    assert "abc.def.ghi" not in s and "XYZ123" not in s and "hunter2" not in s


def test_ops_log_lines_are_structured_and_redacted(caplog):
    from backend.services.kairos.ops_log import ops_event

    with caplog.at_level("INFO", logger="kairos.ops"):
        ops_event("upload_http", rid="r1", td="2026-12-16", http=409, error="api_key=SECRETKEY boom")
    line = caplog.records[-1].getMessage()
    assert line.startswith("kairos_ops event=upload_http rid=r1 td=2026-12-16 http=409")
    assert "SECRETKEY" not in line


def test_ops_log_file_handler_writes_rotating_file(tmp_path):
    from backend.services.kairos import ops_log

    old = ops_log._file_handler
    ops_log._file_handler = None
    try:
        path = ops_log.configure_ops_log_file(str(tmp_path))
        ops_log.ops_event("probe", rid="x")
        ops_log._file_handler.flush()
        assert "event=probe rid=x" in open(path).read()
    finally:
        ops_log._ops_logger.removeHandler(ops_log._file_handler)
        ops_log._file_handler.close()
        ops_log._file_handler = old


# ---------------------------------------------------------------------------
# Part B — isolated Postgres (never production)
# ---------------------------------------------------------------------------

STAGING_URL = os.environ.get("KAIROS_STAGING_DATABASE_URL")
requires_staging_pg = pytest.mark.skipif(
    not STAGING_URL, reason="Set KAIROS_STAGING_DATABASE_URL (isolated local Postgres) for DB tests"
)


@pytest.fixture
def pg(monkeypatch):
    from sqlalchemy import create_engine, text
    from sqlalchemy.engine import make_url
    from sqlalchemy.orm import sessionmaker

    u = make_url(STAGING_URL)
    assert u.host in ("127.0.0.1", "localhost"), "staging DB tests only run against a local DB"
    assert any(t in (u.database or "") for t in ("staging", "test")), "refusing non-staging database"
    engine = create_engine(STAGING_URL, pool_size=12, max_overflow=12, isolation_level="READ_COMMITTED")
    SL = sessionmaker(bind=engine, autocommit=False, autoflush=False, expire_on_commit=False)
    monkeypatch.setattr(pers, "SessionLocal", SL)
    monkeypatch.setattr(svc, "SessionLocal", SL)
    monkeypatch.setattr(pers, "_tables_ready", False)
    pers.ensure_tables()
    with engine.begin() as c:
        c.execute(text(
            "TRUNCATE kairos_uploads, kairos_preopen_stocks, kairos_stage2_sessions, "
            "kairos_stage2_events, kairos_trades RESTART IDENTITY CASCADE"
        ))
    yield SimpleNamespace(engine=engine, SL=SL, q=lambda sql, **p: _q(engine, sql, **p))
    engine.dispose()


def _q(engine, sql: str, **params):
    from sqlalchemy import text

    with engine.begin() as c:
        res = c.execute(text(sql), params)
        return [dict(r) for r in res.mappings().all()] if res.returns_rows else None


def _persist(csv: bytes, *, window: bool = True, rid: str = "r") -> Dict[str, Any]:
    rows = parse_preopen_csv(csv)
    return pers.persist_stage1_upload(
        trade_date=TD,
        filename="x.csv",
        rows=rows,
        csv_sha256=svc.csv_content_sha256(csv),
        request_id=rid,
        uploaded_by=1,
        replace_window_open=window,
        selected_bullish=6,
        selected_bearish=6,
    )


def _snapshot(pg) -> Dict[str, Any]:
    return {
        "uploads": pg.q("SELECT id, csv_sha256, superseded FROM kairos_uploads ORDER BY id"),
        "stocks": pg.q(
            "SELECT id, symbol, confirmation_3, confirmation_4, stage2_state, evaluated_at "
            "FROM kairos_preopen_stocks WHERE trade_date = :td ORDER BY id", td=TD
        ),
        "events": pg.q("SELECT id, symbol, new_state FROM kairos_stage2_events ORDER BY id"),
        "sessions": pg.q("SELECT trade_date, frozen, frozen_at, created_at FROM kairos_stage2_sessions"),
    }


def _start_stage2(pg):
    pg.q(
        "UPDATE kairos_preopen_stocks SET confirmation_3 = 'PASS', confirmation_4 = 'WAITING', "
        "stage2_state = 'WAITING_FOR_CONFIRMATION_4', evaluated_at = NOW() "
        "WHERE trade_date = :td AND symbol = 'BULL1'", td=TD,
    )
    pg.q(
        "INSERT INTO kairos_stage2_events (trade_date, symbol, prev_state, new_state, event_time, bar_time) "
        "VALUES (:td, 'BULL1', 'PREOPEN_QUALIFIED', 'WAITING_FOR_CONFIRMATION_4', NOW(), NOW())", td=TD,
    )


@requires_staging_pg
@pytest.mark.parametrize("entry", ["ensure_tables", "_ensure_tables_locked"])
def test_pg_concurrent_cold_ensure_tables_does_not_deadlock(pg, monkeypatch, entry):
    """Smoke run found 3 cold concurrent uploads deadlocking in DDL. `_ensure_tables_locked`
    bypasses the in-process lock to model separate workers (DB advisory lock only)."""
    for _round in range(3):
        monkeypatch.setattr(pers, "_tables_ready", False)
        barrier = threading.Barrier(4)
        errors: List[BaseException] = []

        def worker():
            try:
                barrier.wait(5)
                getattr(pers, entry)()
            except BaseException as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        assert not errors, errors


@requires_staging_pg
def test_pg_first_upload_creates_stage1_and_session_atomically(pg):
    res = _persist(CSV_A)
    assert res["outcome"] == UPLOAD_OUTCOME_CREATED
    assert res["upload"]["csv_sha256"] == svc.csv_content_sha256(CSV_A)
    assert pg.q("SELECT COUNT(*) AS n FROM kairos_preopen_stocks WHERE trade_date=:td", td=TD)[0]["n"] == 16
    sess = pg.q("SELECT * FROM kairos_stage2_sessions WHERE trade_date=:td", td=TD)
    assert len(sess) == 1 and sess[0]["frozen"] is False and sess[0]["selected_bullish_count"] == 6


@requires_staging_pg
def test_pg_same_csv_is_idempotent_no_writes(pg):
    _persist(CSV_A)
    before = _snapshot(pg)
    res = _persist(CSV_A, rid="r2")
    assert res["outcome"] == UPLOAD_OUTCOME_IDEMPOTENT
    assert _snapshot(pg) == before  # no new upload row, no candidate delete/recreate


@requires_staging_pg
def test_pg_same_csv_after_stage2_started_keeps_c3_c4_and_events(pg):
    _persist(CSV_A)
    _start_stage2(pg)
    before = _snapshot(pg)
    res = _persist(CSV_A, window=False, rid="dup")
    assert res["outcome"] == UPLOAD_OUTCOME_IDEMPOTENT
    after = _snapshot(pg)
    assert after == before
    bull1 = next(s for s in after["stocks"] if s["symbol"] == "BULL1")
    assert bull1["confirmation_3"] == "PASS" and bull1["stage2_state"] == "WAITING_FOR_CONFIRMATION_4"
    assert len(after["events"]) == 1


@requires_staging_pg
def test_pg_different_csv_after_stage2_started_is_conflict_and_nothing_changes(pg):
    _persist(CSV_A)
    _start_stage2(pg)
    before = _snapshot(pg)
    with pytest.raises(KairosUploadConflict) as ei:
        _persist(CSV_B, window=True)
    assert ei.value.code == "STAGE2_STARTED"
    assert ei.value.evidence["events"] == 1 and ei.value.evidence["evaluated_rows"] == 1
    assert _snapshot(pg) == before


@requires_staging_pg
def test_pg_different_csv_after_window_closed_is_conflict(pg):
    _persist(CSV_A)
    before = _snapshot(pg)
    with pytest.raises(KairosUploadConflict) as ei:
        _persist(CSV_B, window=False)
    assert ei.value.code == "DIFFERENT_CSV_EXISTS"
    assert _snapshot(pg) == before


@requires_staging_pg
def test_pg_different_csv_premarket_without_stage2_replaces_safely(pg):
    first = _persist(CSV_A)
    res = _persist(CSV_B, window=True)
    assert res["outcome"] == UPLOAD_OUTCOME_REPLACED
    assert res["replaced_upload_id"] == first["upload"]["id"]
    ups = pg.q("SELECT id, superseded FROM kairos_uploads ORDER BY id")
    assert [u["superseded"] for u in ups] == [True, False]
    assert pg.q("SELECT COUNT(*) AS n FROM kairos_preopen_stocks WHERE trade_date=:td", td=TD)[0]["n"] == 10
    assert len(pg.q("SELECT * FROM kairos_stage2_sessions")) == 1
    # Re-uploading the original after a replace is a fresh (safe) replace, not a unique violation.
    assert _persist(CSV_A, window=True)["outcome"] == UPLOAD_OUTCOME_REPLACED


@requires_staging_pg
def test_pg_frozen_session_is_never_replaced(pg):
    _persist(CSV_A)
    pg.q("UPDATE kairos_stage2_sessions SET frozen = TRUE, frozen_at = NOW() WHERE trade_date=:td", td=TD)
    before = _snapshot(pg)
    with pytest.raises(KairosUploadConflict) as ei:
        _persist(CSV_B, window=True)
    assert ei.value.code == "STAGE2_STARTED" and ei.value.evidence["frozen_sessions"] == 1
    assert _snapshot(pg) == before


@requires_staging_pg
def test_pg_legacy_unhashed_upload_with_stage2_is_protected(pg):
    """Deploy-day case: today's rows came from the old (unhashed) upload path."""
    _persist(CSV_A)
    pg.q("UPDATE kairos_uploads SET csv_sha256 = NULL")
    _start_stage2(pg)
    before = _snapshot(pg)
    for csv in (CSV_A, CSV_B):
        with pytest.raises(KairosUploadConflict):
            _persist(csv, window=True)
    assert _snapshot(pg) == before


@requires_staging_pg
def test_pg_concurrent_duplicate_uploads_create_exactly_one(pg):
    n = 6
    barrier = threading.Barrier(n)
    outcomes: List[str] = []
    errors: List[BaseException] = []

    def worker(i: int):
        try:
            barrier.wait(5)
            outcomes.append(_persist(CSV_A, rid=f"c{i}")["outcome"])
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(20)
    assert not errors, errors
    assert sorted(outcomes) == sorted([UPLOAD_OUTCOME_CREATED] + [UPLOAD_OUTCOME_IDEMPOTENT] * (n - 1))
    assert len(pg.q("SELECT id FROM kairos_uploads")) == 1
    assert pg.q("SELECT COUNT(*) AS n FROM kairos_preopen_stocks WHERE trade_date=:td", td=TD)[0]["n"] == 16
    assert len(pg.q("SELECT * FROM kairos_stage2_sessions")) == 1


@requires_staging_pg
def test_pg_unique_index_allows_only_one_active_hashed_upload_per_day(pg):
    from sqlalchemy.exc import IntegrityError

    _persist(CSV_A)
    with pytest.raises(IntegrityError):
        pg.q(
            "INSERT INTO kairos_uploads (trade_date, filename, csv_sha256, superseded) VALUES (:td, 'x', :s, FALSE)",
            td=TD, s="f" * 64,
        )


@requires_staging_pg
def test_pg_replace_refused_while_stage2_cycle_lock_held(pg):
    _persist(CSV_A)
    assert pers.try_advisory_lock(PG_LOCK_KAIROS_1M_CYCLE)
    try:
        with pytest.raises(KairosUploadConflict) as ei:
            _persist(CSV_B, window=True)
        assert ei.value.code == "STAGE2_CYCLE_RUNNING"
    finally:
        pers.advisory_unlock(PG_LOCK_KAIROS_1M_CYCLE)


@requires_staging_pg
def test_pg_replace_refused_while_other_worker_holds_cycle_lock(pg):
    from sqlalchemy import create_engine, text

    _persist(CSV_A)
    other_worker = create_engine(STAGING_URL, poolclass=__import__("sqlalchemy.pool", fromlist=["NullPool"]).NullPool)
    conn = other_worker.connect()
    try:
        assert conn.execute(text("SELECT pg_try_advisory_lock(:k)"), {"k": PG_LOCK_KAIROS_1M_CYCLE}).scalar()
        conn.commit()
        with pytest.raises(KairosUploadConflict) as ei:
            _persist(CSV_B, window=True)
        assert ei.value.code == "STAGE2_CYCLE_RUNNING"
    finally:
        conn.execute(text("SELECT pg_advisory_unlock(:k)"), {"k": PG_LOCK_KAIROS_1M_CYCLE})
        conn.close()
        other_worker.dispose()
    assert _persist(CSV_B, window=True)["outcome"] == UPLOAD_OUTCOME_REPLACED


@requires_staging_pg
def test_pg_upload_lock_timeout_reports_in_progress(pg, monkeypatch):
    from sqlalchemy import text

    monkeypatch.setattr(pers, "UPLOAD_LOCK_TIMEOUT_MS", 300)
    holder = pg.SL()
    try:
        holder.execute(text("SELECT pg_advisory_xact_lock(:ns, :k)"), {"ns": PG_LOCK_KAIROS_UPLOAD_NS, "k": TD.toordinal()})
        with pytest.raises(KairosUploadConflict) as ei:
            _persist(CSV_A)
        assert ei.value.code == "UPLOAD_IN_PROGRESS"
    finally:
        holder.rollback()
        holder.close()
    assert _persist(CSV_A)["outcome"] == UPLOAD_OUTCOME_CREATED


def _service_mocks(now: datetime):
    fut = {f"{p}{i}": {"fut_instrument_key": f"NSE_FO|{p}{i}", "fut_symbol": f"{p}{i} FUT", "lot_size": 100}
           for p in ("BULL", "BEAR") for i in range(1, 9)}
    boom = AssertionError("not allowed in upload path")
    return [
        mock.patch.object(svc, "_now_ist", return_value=now),
        mock.patch.object(svc, "resolve_equity_keys", side_effect=lambda syms: {s: f"NSE_EQ|{s}" for s in syms}),
        mock.patch.object(svc, "sector_badges_for_symbols", return_value={}),
        mock.patch.object(svc, "resolve_futures_contracts",
                          side_effect=lambda syms: {s: fut[s] for s in syms if s in fut}),
        mock.patch.object(svc, "run_1m_cycle", side_effect=boom),
    ]


@requires_staging_pg
def test_pg_service_end_to_end_idempotent_then_protected(pg):
    from contextlib import ExitStack

    with ExitStack() as st:
        for p in _service_mocks(_ist(8, 55)):
            st.enter_context(p)
        first = svc.process_csv_upload(raw_bytes=CSV_A, filename="a.csv", trade_date=TD, request_id="e1")
        assert first["outcome"] == UPLOAD_OUTCOME_CREATED
        assert first["stage1"]["selected_bullish"] == 8 and first["stage1"]["selected_bearish"] == 7
        sel = pg.q(
            "SELECT symbol, fut_instrument_key FROM kairos_preopen_stocks "
            "WHERE trade_date=:td AND stage2_selected ORDER BY symbol", td=TD,
        )
        assert len(sel) == 15 and all(r["fut_instrument_key"] for r in sel)
        resolve_calls = svc.resolve_futures_contracts.call_count
        again = svc.process_csv_upload(raw_bytes=CSV_A, filename="a.csv", trade_date=TD, request_id="e2")
        assert again["outcome"] == UPLOAD_OUTCOME_IDEMPOTENT and again["upload_id"] == first["upload_id"]
        assert svc.resolve_futures_contracts.call_count == resolve_calls  # fast path, no re-enrichment

    _start_stage2(pg)
    before = _snapshot(pg)
    with ExitStack() as st:
        for p in _service_mocks(_ist(9, 20)):
            st.enter_context(p)
        with pytest.raises(KairosUploadConflict):
            svc.process_csv_upload(raw_bytes=CSV_B, filename="b.csv", trade_date=TD, request_id="e3")
        dup = svc.process_csv_upload(raw_bytes=CSV_A, filename="a.csv", trade_date=TD, request_id="e4")
        assert dup["outcome"] == UPLOAD_OUTCOME_IDEMPOTENT
    assert _snapshot(pg) == before


@requires_staging_pg
def test_pg_http_upload_then_ws_arm_with_persisted_keys_and_live_reconcile(pg):
    from contextlib import ExitStack

    from fastapi.testclient import TestClient

    captured: List[List[str]] = []

    def fake_set(name, keys, lock_sec=0.0):
        captured.append(sorted(keys))
        return {"ok": True, "total_subscribed": len(keys), "priority_lock": False}

    with ExitStack() as st:
        for p in _service_mocks(_ist(9, 5)):
            st.enter_context(p)
        st.enter_context(mock.patch("backend.services.upstox_market_feed.set_priority_feed_provider_keys", side_effect=fake_set))
        client = TestClient(_make_app())
        r = client.post("/api/kairos/upload", files={"file": ("a.csv", CSV_A, "text/csv")},
                        data={"trade_date": TD.isoformat()})
        assert r.status_code == 200, r.text
        assert r.json()["status"]["ws"] == "PENDING"
        # Background arm ran after the response using the persisted FUT keys.
        assert len(captured) == 1 and len(captured[0]) == 15
        assert all(k.startswith("NSE_FO|") for k in captured[0])

        # Duplicate submit (e.g. browser timeout then manual re-click) is idempotent.
        r2 = client.post("/api/kairos/upload", files={"file": ("a.csv", CSV_A, "text/csv")},
                         data={"trade_date": TD.isoformat()})
        assert r2.status_code == 200 and r2.json()["idempotent"] is True
        assert len(pg.q("SELECT id FROM kairos_uploads")) == 1

        # Different CSV pre-09:15 with no Stage 2 data is a safe replace.
        r3 = client.post("/api/kairos/upload", files={"file": ("b.csv", CSV_B, "text/csv")},
                         data={"trade_date": TD.isoformat()})
        assert r3.status_code == 200 and r3.json()["outcome"] == UPLOAD_OUTCOME_REPLACED

        live = client.get(f"/api/kairos/live?trade_date={TD.isoformat()}").json()
        assert live["setup"]["csv_uploaded"] is True
        assert live["setup"]["csv_sha256"] == svc.csv_content_sha256(CSV_B)
        assert live["setup"]["stage1_complete"] is True and live["setup"]["session_persisted"] is True
        assert live["setup"]["mode"] == "OBSERVATION"
        assert live["ws"]["state"]["status"] in ("OK", "FAILED")
        assert len(live["bullish"]) <= 10 and len(live["bearish"]) <= 10

        # Retry endpoint re-arms idempotently with the same de-duplicated key set.
        n_before = len(captured)
        rr = client.post(f"/api/kairos/arm-ws?trade_date={TD.isoformat()}")
        assert rr.status_code == 200
        assert captured[-1] == captured[n_before - 1]
