#!/usr/bin/env python3
"""Local before/after simulation of the 2026-12-16 candle write storm (no DB, no network).

Scenario: N instruments tick in 09:18; the feed reconnects at 09:18:31 and marks P bars
PARTIAL; then F frames (0.3 s apart) each carry T ticks.

OLD = candle_builder.py at git ``HEAD`` driven the way the old feed drove it (per tick:
ingest_tick + global flush_closed; every emit = one synchronous upsert + commit; open bars
persisted with the 2 s debounce).
NEW = working-tree builder + feed path (per-frame flush_closed, changed-only coalesced
writer, one commit per drained batch).

Usage:
  DATABASE_URL=postgresql://nouser:nopass@127.0.0.1:1/nodb_local_only \
    python scripts/kairos_candle_write_storm_sim.py --instruments 300 --partial 180 --frames 200
"""
from __future__ import annotations

import argparse
import importlib.util
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import pytz  # noqa: E402

IST = pytz.timezone("Asia/Kolkata")


def _ts(h: int, m: int, s: float = 0.0) -> datetime:
    return IST.localize(datetime(2026, 12, 16, h, m, 0)) + timedelta(seconds=s)


def _load_old_builder():
    src = subprocess.check_output(
        ["git", "show", "HEAD:backend/services/open_low_high/candle_builder.py"], cwd=ROOT, text=True
    )
    path = Path(tempfile.mkdtemp()) / "old_candle_builder.py"
    path.write_text(src)
    spec = importlib.util.spec_from_file_location("old_candle_builder", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["old_candle_builder"] = mod
    spec.loader.exec_module(mod)  # type: ignore[union-attr]
    return mod


def run_old(n: int, p: int, frames: int, tpf: int) -> dict:
    ob = _load_old_builder()
    clock = {"now": _ts(9, 18)}
    writes = {"n": 0}
    b = ob.MinuteCandleBuilder(on_closed=lambda c: writes.__setitem__("n", writes["n"] + 1), now_fn=lambda: clock["now"])
    last_flush: dict = {}
    iks = [f"NSE_FO|{i}" for i in range(n)]

    def tick(ik: str, ts: datetime, ltp: float, mono: float) -> None:
        c = b.ingest_tick(ob.TickEvent(instrument_key=ik, ltp=ltp, exchange_ts=ts))
        b.flush_closed()
        if c is not None and c.state != ob.STATE_CLOSED:
            k = (ik, c.minute_start)
            if mono - last_flush.get(k, 0.0) >= 2.0:
                writes["n"] += 1
                last_flush[k] = mono

    for i, ik in enumerate(iks):
        clock["now"] = _ts(9, 18, 5 + i % 25)
        tick(ik, clock["now"], 100.0 + i, 1000.0)
    clock["now"] = _ts(9, 18, 31)
    b.mark_partial_on_reconnect(iks[:p])
    base = writes["n"]
    t0 = time.perf_counter()
    for f in range(frames):
        clock["now"] = _ts(9, 18, 31 + 0.3 * f)
        for j in range(tpf):
            tick(iks[(f * tpf + j) % n], clock["now"], 100.0 + (f % 7), 1031.0 + 0.3 * f)
    sim_sec = frames * 0.3
    w = writes["n"] - base
    return {"writes": w, "commits": w, "upserts_per_sim_sec": round(w / sim_sec, 1),
            "commits_per_sim_sec": round(w / sim_sec, 1), "cpu_sec": round(time.perf_counter() - t0, 2)}


def run_new(n: int, p: int, frames: int, tpf: int) -> dict:
    from unittest import mock

    from backend.services import upstox_market_feed as umf
    from backend.services import ws_candle_writer as wcw
    from backend.services.open_low_high import candle_builder as cb

    clock = {"now": _ts(9, 18)}
    commits = {"n": 0}

    class _S:
        def commit(self):
            commits["n"] += 1

        def rollback(self):
            pass

        def close(self):
            pass

    w = wcw.WsCandleWriter(session_factory=_S, batch_write_fn=lambda db, k, rows: None,
                           flush_interval_sec=3600, max_batch=500)
    w._feed_hooks_installed = True
    b = cb.MinuteCandleBuilder(on_closed=umf._on_closed_1m_persist, now_fn=lambda: clock["now"])
    wcw.install_writer(w)
    iks = [f"NSE_FO|{i}" for i in range(n)]
    with mock.patch.object(cb, "_GLOBAL_BUILDER", b), mock.patch.object(umf, "_WS_1M_STATE", {}), \
            mock.patch.object(umf, "_WS_1M_KEYS_BY_IK", {}), mock.patch.object(umf, "_WS_1M_LAST_FLUSH", {}):
        for i, ik in enumerate(iks):
            clock["now"] = _ts(9, 18, 5 + i % 25)
            umf._update_ws_1m_candle(ik, 100.0 + i, None, 1000.0, exchange_ts=clock["now"])
        clock["now"] = _ts(9, 18, 31)
        b.mark_partial_on_reconnect(iks[:p])
        w.flush_now()
        base_rows, base_commits = w.metrics()["counters"]["rows_written"], commits["n"]
        t0 = time.perf_counter()
        for f in range(frames):
            clock["now"] = _ts(9, 18, 31 + 0.3 * f)
            for j in range(tpf):
                umf._update_ws_1m_candle(iks[(f * tpf + j) % n], 100.0 + (f % 7), None, 1031.0 + 0.3 * f,
                                         exchange_ts=clock["now"])
            b.flush_closed()
            if f % 1 == 0:  # writer drains every 0.25 s in production ≈ once per frame here
                w.flush_now()
        cpu = time.perf_counter() - t0
    w.stop()
    sim_sec = frames * 0.3
    rows = w.metrics()["counters"]["rows_written"] - base_rows
    cm = commits["n"] - base_commits
    c = w.metrics()["counters"]
    return {"writes": rows, "commits": cm, "upserts_per_sim_sec": round(rows / sim_sec, 1),
            "commits_per_sim_sec": round(cm / sim_sec, 1), "unchanged_skipped": c["unchanged_skipped"],
            "coalesced": c["coalesced"], "builder": {k: b.stats()[k] for k in
                                                     ("closed_total", "closed_partial_total", "emits_total",
                                                      "partial_open", "open_bars")},
            "cpu_sec": round(cpu, 2)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--instruments", type=int, default=300)
    ap.add_argument("--partial", type=int, default=180)
    ap.add_argument("--frames", type=int, default=200)
    ap.add_argument("--ticks-per-frame", type=int, default=60)
    a = ap.parse_args()
    args = (a.instruments, a.partial, a.frames, a.ticks_per_frame)
    print(f"scenario instruments={a.instruments} partial={a.partial} frames={a.frames} "
          f"ticks/frame={a.ticks_per_frame} simulated={a.frames * 0.3:.0f}s")
    print("OLD (git HEAD):", run_old(*args))
    print("NEW (working tree):", run_new(*args))


if __name__ == "__main__":
    main()
