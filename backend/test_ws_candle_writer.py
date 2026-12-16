"""WsCandleWriter: changed-only, coalesced, batched candle writes + safeguards (no DB, no network)."""
from __future__ import annotations

import threading
from typing import Any, Dict, List, Tuple

from backend.services.ws_candle_writer import (
    WsCandleWriter,
    evaluate_safeguards,
    thresholds_from_settings,
)


class _FakeSession:
    def __init__(self, log: Dict[str, int]) -> None:
        self.log = log

    def commit(self) -> None:
        self.log["commits"] += 1

    def rollback(self) -> None:
        self.log["rollbacks"] += 1

    def close(self) -> None:
        self.log["closes"] += 1


def _writer(fail: bool = False, **kw: Any) -> Tuple[WsCandleWriter, Dict[str, int], List[Tuple[str, int]]]:
    log = {"commits": 0, "rollbacks": 0, "closes": 0}
    calls: List[Tuple[str, int]] = []

    def _batch(db: Any, kind: str, rows: List[Dict[str, Any]]) -> None:
        if fail:
            raise RuntimeError("db down")
        calls.append((kind, len(rows)))

    clock = {"t": 1000.0}
    w = WsCandleWriter(
        session_factory=lambda: _FakeSession(log),
        batch_write_fn=_batch,
        mono_fn=lambda: clock["t"],
        **kw,
    )
    w._test_clock = clock  # type: ignore[attr-defined]
    return w, log, calls


def _row(ik: str, close: float) -> Dict[str, Any]:
    return {"ik": ik, "open": 100.0, "high": 101.0, "low": 99.0, "close": close}


def test_unchanged_rows_are_never_written_twice():
    w, log, calls = _writer()
    assert w.submit("ws_1m", ("A", "09:18"), _row("A", 100.5)) is True
    assert w.flush_now() == 1
    for _ in range(1000):
        assert w.submit("ws_1m", ("A", "09:18"), _row("A", 100.5)) is False
    assert w.flush_now() == 0
    assert log["commits"] == 1
    c = w.metrics()["counters"]
    assert c["rows_written"] == 1
    assert c["unchanged_skipped"] == 1000


def test_pending_updates_coalesce_to_latest_content():
    w, log, calls = _writer()
    for i in range(50):
        w.submit("ws_1m", ("A", "09:18"), _row("A", 100.0 + i))
    assert w.metrics()["pending"] == 1
    assert w.flush_now() == 1
    assert calls == [("ws_1m", 1)]
    assert w.metrics()["counters"]["coalesced"] == 49


def test_one_commit_per_batch_and_kind_order():
    w, log, calls = _writer(max_batch=500)
    for i in range(300):
        w.submit("orderflow_latest", f"K{i}", {"ik": f"K{i}", "ltp": float(i)})
        w.submit("ws_1m", (f"K{i}", "09:18"), _row(f"K{i}", float(i)))
    assert w.flush_now() == 600
    # 600 rows → 2 batches of ≤500 → 2 commits (not 600).
    assert log["commits"] == 2
    assert all(k in ("ws_1m", "orderflow_latest") for k, _ in calls)
    first_batch_kinds = [k for k, _ in calls[:2]]
    assert first_batch_kinds[0] == "ws_1m"  # ws_1m written before orderflow_latest within a batch


def test_failed_batch_rolls_back_requeues_and_alerts():
    w, log, calls = _writer(fail=True, flush_interval_sec=0.0)
    w.submit("ws_1m", ("A", "09:18"), _row("A", 100.5))
    assert w._write_one_batch() == 0
    m = w.metrics()
    assert log["rollbacks"] == 1 and log["commits"] == 0
    assert m["pending"] == 1  # requeued, not lost
    assert m["counters"]["write_errors"] == 1
    assert "write_errors" in m["active_alerts"]
    for _ in range(4):
        w._write_one_batch()
    m = w.metrics()
    assert m["pending"] == 0
    assert m["counters"]["dropped_failed"] == 1  # dropped only after retries, and counted


def test_backpressure_drops_oldest_counted_and_alerted():
    w, _log, _calls = _writer(max_pending=10)
    for i in range(15):
        w.submit("ws_1m", (f"K{i}", "09:18"), _row(f"K{i}", float(i)))
    m = w.metrics()
    assert m["pending"] == 10
    assert m["counters"]["dropped_backpressure"] == 5
    assert "backlog_overflow" in m["active_alerts"]


def test_duplicate_writer_start_is_blocked_and_counted():
    w, _log, _calls = _writer(flush_interval_sec=0.01)
    try:
        assert w.start() is True
        assert w.start() is False
        assert w.metrics()["counters"]["duplicate_writer_start_blocked"] == 1
        assert sum(1 for t in threading.enumerate() if t.name == "ws-candle-writer" and t.is_alive()) >= 1
    finally:
        w.stop()


def test_concurrent_submitters_write_each_bar_once():
    w, log, calls = _writer()
    barrier = threading.Barrier(8)

    def _worker() -> None:
        barrier.wait()
        for _ in range(200):
            w.submit("ws_1m", ("A", "09:18"), _row("A", 100.5))

    ts = [threading.Thread(target=_worker) for _ in range(8)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert w.flush_now() == 1
    assert w.metrics()["counters"]["rows_written"] == 1


def test_safeguards_raise_and_clear_alerts():
    w, _log, _calls = _writer()
    th = thresholds_from_settings(object())
    active = evaluate_safeguards(
        w,
        builder_stats={"oldest_open_past_end_sec": 600.0, "partial_open": 180},
        feed_metrics={"feed_threads_alive": 2, "last_frame_ingest_ms": 9000.0},
        thresholds=th,
        market_hours=True,
    )
    assert set(active) >= {"stale_open_bar", "duplicate_feed_threads", "frame_ingest_slow"}
    active = evaluate_safeguards(
        w,
        builder_stats={"oldest_open_past_end_sec": 0.0, "partial_open": 0},
        feed_metrics={"feed_threads_alive": 1, "last_frame_ingest_ms": 20.0},
        thresholds=th,
        market_hours=True,
    )
    assert active == {}
    assert w.metrics()["active_alerts"] == {}


def test_write_rate_alert_uses_market_vs_offhours_threshold():
    w, _log, _calls = _writer()
    for i in range(60 * 60):  # 3600 rows in the 60s window → 60/s
        w.submit("ws_1m", (f"K{i}", "09:18"), _row(f"K{i}", float(i)))
    w.flush_now()
    th = thresholds_from_settings(object())
    base = {"builder_stats": {}, "feed_metrics": {}, "thresholds": th}
    assert "write_rate_high" not in evaluate_safeguards(w, market_hours=True, **base)
    assert "write_rate_high" in evaluate_safeguards(w, market_hours=False, **base)
