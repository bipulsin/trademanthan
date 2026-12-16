"""Gate 2A: 180-PARTIAL candle write storm against a REAL local Postgres (old vs new write path).

Same scenario as scripts/kairos_candle_write_storm_sim.py (N instruments tick in 09:18, feed
reconnects 09:18:31, P bars PARTIAL, frames every 0.3 s with T ticks each), but every write
really hits Postgres:

OLD = ddf728c0 candle_builder, driven like the old feed: per tick ingest + flush_closed, every
      emit and every debounced open-bar persist = synchronous upsert + COMMIT on the feed thread.
      SQL = ddf728c0 upsert (current SET clause, without the new "changed-only" WHERE guard).
NEW = working-tree builder + feed path, real WsCandleWriter thread + umf._batch_write.

Feed latency = per-frame processing time on the feed thread, and lag = how far frame
completion falls behind the 0.3 s frame schedule.

    STORM_PG_URL=postgresql://kairos@127.0.0.1:55433/kairos_staging_local \
    DATABASE_URL=$STORM_PG_URL PYTHONPATH=. python3 docs/kairos-reports/2026-12-16/raw/gate2a/pg_storm_sim.py
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

import pytz
from sqlalchemy import create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

ROOT = Path(__file__).resolve().parents[5]
sys.path.insert(0, str(ROOT))
URL = os.environ["STORM_PG_URL"]
_u = make_url(URL)
assert _u.host in ("127.0.0.1", "localhost"), "local DB only"
assert any(t in (_u.database or "") for t in ("staging", "test")), "refusing non-staging database"

from backend.services import upstox_market_feed as umf  # noqa: E402
from backend.services import ws_candle_writer as wcw  # noqa: E402
from backend.services.open_low_high import candle_builder as cb  # noqa: E402

IST = pytz.timezone("Asia/Kolkata")
FRAME_SEC = 0.3
OLD_SQL = umf._WS_1M_UPSERT_SQL.split("\nWHERE\n")[0]
DDL = """CREATE TABLE IF NOT EXISTS upstox_ws_intraday_1m (
    instrument_key TEXT NOT NULL, candle_time TIMESTAMPTZ NOT NULL,
    open DOUBLE PRECISION NOT NULL, high DOUBLE PRECISION NOT NULL,
    low DOUBLE PRECISION NOT NULL, close DOUBLE PRECISION NOT NULL,
    oi_open BIGINT, oi_high BIGINT, oi_low BIGINT, oi_close BIGINT, volume BIGINT,
    bid_depth_qty BIGINT, ask_depth_qty BIGINT, tbq BIGINT, tsq BIGINT, candle_source TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT pk_upstox_ws_intraday_1m PRIMARY KEY (instrument_key, candle_time))"""


def _ts(h, m, s=0.0):
    return IST.localize(datetime(2026, 12, 16, h, m, 0)) + timedelta(seconds=s)


def _pg_stats():
    eng = create_engine(URL, poolclass=__import__("sqlalchemy.pool", fromlist=["NullPool"]).NullPool)
    with eng.connect() as c:
        c.execute(text("SELECT pg_stat_clear_snapshot()"))
        x = c.execute(text("SELECT xact_commit FROM pg_stat_database WHERE datname=current_database()")).scalar()
        t = c.execute(text("SELECT coalesce(n_tup_ins,0)+coalesce(n_tup_upd,0) FROM pg_stat_user_tables "
                           "WHERE relname='upstox_ws_intraday_1m'")).scalar()
    eng.dispose()
    return int(x or 0), int(t or 0)


def _reset():
    eng = create_engine(URL)
    with eng.begin() as c:
        c.execute(text(DDL))
        c.execute(text("TRUNCATE upstox_ws_intraday_1m"))
    eng.dispose()
    time.sleep(1.2)


def _pct(v, q):
    if not v:
        return None
    s = sorted(v)
    return round(s[min(len(s) - 1, int(round(q * (len(s) - 1))))], 1)


def _latency(frame_ms, lags):
    return {"frame_ms_p50": _pct(frame_ms, .5), "frame_ms_p95": _pct(frame_ms, .95), "frame_ms_max": round(max(frame_ms), 1),
            "lag_sec_final": round(lags[-1], 2), "lag_sec_max": round(max(lags), 2)}


def _load_old_builder():
    src = subprocess.check_output(["git", "show", "ddf728c0:backend/services/open_low_high/candle_builder.py"],
                                  cwd=ROOT, text=True)
    p = Path(tempfile.mkdtemp()) / "old_candle_builder.py"
    p.write_text(src)
    spec = importlib.util.spec_from_file_location("old_candle_builder", p)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["old_candle_builder"] = mod
    spec.loader.exec_module(mod)
    return mod


def run_old(n, p, frames, tpf, wall_cap):
    _reset()
    ob = _load_old_builder()
    eng = create_engine(URL, pool_size=5, max_overflow=5)
    SL = sessionmaker(bind=eng, autocommit=False, autoflush=False)
    ctr = {"commits": 0}

    def sync_write(ik, minute_iso, cdict):
        db = SL()
        try:
            db.execute(text(OLD_SQL), umf._ws_1m_params(ik, minute_iso, cdict))
            db.commit()
            ctr["commits"] += 1
        finally:
            db.close()

    clock = {"now": _ts(9, 18)}
    b = ob.MinuteCandleBuilder(
        on_closed=lambda c: sync_write(c.instrument_key, c.minute_start.isoformat(), c.to_persist_dict()),
        now_fn=lambda: clock["now"])
    last_flush = {}
    iks = [f"NSE_FO|{i}" for i in range(n)]

    def tick(ik, ts, ltp, mono):
        c = b.ingest_tick(ob.TickEvent(instrument_key=ik, ltp=ltp, exchange_ts=ts))
        b.flush_closed()
        if c is not None and c.state != ob.STATE_CLOSED:
            k = (ik, c.minute_start)
            if mono - last_flush.get(k, 0.0) >= 2.0:
                sync_write(ik, c.minute_start.isoformat(), c.to_persist_dict())
                last_flush[k] = mono

    for i, ik in enumerate(iks):
        clock["now"] = _ts(9, 18, 5 + i % 25)
        tick(ik, clock["now"], 100.0 + i, 1000.0)
    clock["now"] = _ts(9, 18, 31)
    b.mark_partial_on_reconnect(iks[:p])
    x0, t0 = _pg_stats()
    c0 = ctr["commits"]
    frame_ms, lags, storm = [], [], []
    start = time.perf_counter()
    done = 0
    for f in range(frames):
        fs = time.perf_counter()
        cf = ctr["commits"]
        clock["now"] = _ts(9, 18, 31 + FRAME_SEC * f)
        for j in range(tpf):
            tick(iks[(f * tpf + j) % n], clock["now"], 100.0 + (f % 7), 1031.0 + FRAME_SEC * f)
        end = time.perf_counter()
        frame_ms.append((end - fs) * 1000)
        lags.append(max(0.0, (end - start) - FRAME_SEC * (f + 1)))
        if clock["now"] >= _ts(9, 19):  # PARTIAL bars should have closed: storm phase
            storm.append((ctr["commits"] - cf, (end - fs) * 1000))
        done = f + 1
        if end - start > wall_cap:
            break
    wall = time.perf_counter() - start
    eng.dispose()
    time.sleep(1.2)
    x1, t1 = _pg_stats()
    commits = ctr["commits"] - c0
    sim = done * FRAME_SEC
    storm_out = None
    if storm:
        sc = sum(c for c, _ in storm)
        sms = sum(m for _, m in storm) / 1000.0
        storm_out = {"frames": len(storm), "commits": sc, "commits_per_frame_avg": round(sc / len(storm), 1),
                     "demand_commits_per_sim_sec": round(sc / (len(storm) * FRAME_SEC), 1),
                     "achieved_commits_per_wall_sec": round(sc / sms, 1),
                     "frame_ms_p50": _pct([m for _, m in storm], .5), "frame_ms_max": round(max(m for _, m in storm), 1)}
    return {"frames_done": done, "simulated_sec": round(sim, 1), "wall_sec": round(wall, 1),
            "app_commits": commits, "pg_xact_commit_delta": x1 - x0, "pg_rows_ins_upd_delta": t1 - t0,
            "commits_per_wall_sec": round(commits / wall, 1), "rows_per_wall_sec": round((t1 - t0) / wall, 1),
            "storm_phase": storm_out, **_latency(frame_ms, lags)}


def run_new(n, p, frames, tpf):
    _reset()
    eng = create_engine(URL, pool_size=5, max_overflow=5)
    SL = sessionmaker(bind=eng, autocommit=False, autoflush=False)
    clock = {"now": _ts(9, 18)}
    w = wcw.WsCandleWriter(session_factory=SL, batch_write_fn=umf._batch_write, flush_interval_sec=0.25, max_batch=500)
    w._feed_hooks_installed = True
    prev = wcw.install_writer(w)
    b = cb.MinuteCandleBuilder(on_closed=umf._on_closed_1m_persist, now_fn=lambda: clock["now"])
    iks = [f"NSE_FO|{i}" for i in range(n)]
    frame_ms, lags = [], []
    with mock.patch.object(cb, "_GLOBAL_BUILDER", b), mock.patch.object(umf, "_WS_1M_STATE", {}), \
            mock.patch.object(umf, "_WS_1M_KEYS_BY_IK", {}), mock.patch.object(umf, "_WS_1M_LAST_FLUSH", {}):
        for i, ik in enumerate(iks):
            clock["now"] = _ts(9, 18, 5 + i % 25)
            umf._update_ws_1m_candle(ik, 100.0 + i, None, 1000.0, exchange_ts=clock["now"])
        clock["now"] = _ts(9, 18, 31)
        b.mark_partial_on_reconnect(iks[:p])
        w.flush_now()
        time.sleep(1.2)
        x0, t0 = _pg_stats()
        c0 = w.metrics()["counters"]
        w.start()
        storm_start = None
        start = time.perf_counter()
        for f in range(frames):
            target = start + FRAME_SEC * f
            delay = target - time.perf_counter()
            if delay > 0:
                time.sleep(delay)  # real-time pacing; the writer thread drains concurrently
            fs = time.perf_counter()
            clock["now"] = _ts(9, 18, 31 + FRAME_SEC * f)
            if storm_start is None and clock["now"] >= _ts(9, 19):
                storm_start = (dict(w.metrics()["counters"]), f, time.perf_counter())
            mono = 1031.0 + FRAME_SEC * f
            for j in range(tpf):
                umf._update_ws_1m_candle(iks[(f * tpf + j) % n], 100.0 + (f % 7), None, mono, exchange_ts=clock["now"])
            b.flush_closed()
            end = time.perf_counter()
            frame_ms.append((end - fs) * 1000)
            lags.append(max(0.0, end - (start + FRAME_SEC * (f + 1))))
        w.stop()
        w.flush_now()
        wall = time.perf_counter() - start
    wcw.install_writer(prev)
    c1 = w.metrics()["counters"]
    eng.dispose()
    time.sleep(1.2)
    x1, t1 = _pg_stats()
    rows = c1["rows_written"] - c0["rows_written"]
    commits = c1["commits"] - c0["commits"]
    sim = frames * FRAME_SEC
    st = b.stats()
    storm_out = None
    if storm_start is not None:
        sc0, sf, _ = storm_start
        n_storm = frames - sf
        s_commits = c1["commits"] - sc0["commits"]
        s_rows = c1["rows_written"] - sc0["rows_written"]
        s_ms = frame_ms[sf:]
        storm_out = {"frames": n_storm, "commits": s_commits, "rows_written": s_rows,
                     "commits_per_sim_sec": round(s_commits / (n_storm * FRAME_SEC), 2),
                     "rows_per_sim_sec": round(s_rows / (n_storm * FRAME_SEC), 1),
                     "frame_ms_p50": _pct(s_ms, .5), "frame_ms_max": round(max(s_ms), 1)}
    return {"frames_done": frames, "storm_phase": storm_out, "simulated_sec": round(sim, 1), "wall_sec": round(wall, 1),
            "app_commits": commits, "app_rows_written": rows, "pg_xact_commit_delta": x1 - x0,
            "pg_rows_ins_upd_delta": t1 - t0, "commits_per_wall_sec": round(commits / wall, 2),
            "rows_per_wall_sec": round((t1 - t0) / wall, 1), "unchanged_skipped": c1["unchanged_skipped"],
            "write_errors": c1["write_errors"],
            "builder": {k: st.get(k) for k in ("closed_total", "closed_partial_total", "emits_total", "partial_open")},
            **_latency(frame_ms, lags)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--instruments", type=int, default=300)
    ap.add_argument("--partial", type=int, default=180)
    ap.add_argument("--ticks-per-frame", type=int, default=60)
    ap.add_argument("--old-frames", type=int, default=200)
    ap.add_argument("--new-frames", type=int, default=200)
    ap.add_argument("--old-wall-cap", type=float, default=120.0)
    a = ap.parse_args()
    base = (a.instruments, a.partial)
    out = {"scenario": vars(a), "old_sql_note": "ddf728c0 SET clause; no changed-only WHERE guard",
           "storm_note": "storm phase = frames at/after 09:19:00, when the 180 PARTIAL bars should have closed"}
    out["OLD_ddf728c0"] = run_old(*base, a.old_frames, a.ticks_per_frame, a.old_wall_cap)
    out["NEW_working_tree"] = run_new(*base, a.new_frames, a.ticks_per_frame)
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
