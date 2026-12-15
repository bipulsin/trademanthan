#!/usr/bin/env python3
"""Isolated multi-worker advisory-lock probe for KAIROS staging Postgres.

Usage:
  DATABASE_URL=postgresql://kairos:kairos_stage@127.0.0.1:55432/kairos_staging \\
    python3 scripts/kairos_staging_lock_probe.py

Does not touch production. Creates a tiny probe table only in the staging DB.
"""

from __future__ import annotations

import multiprocessing as mp
import os
import sys
import time
from datetime import datetime, timezone


LOCK_KEY = 81452001  # PG_LOCK_KAIROS_1M_CYCLE


def _ts() -> str:
    return datetime.now(timezone.utc).isoformat()


def worker(url: str, wid: int, hold: float, q: mp.Queue) -> None:
    os.environ["DATABASE_URL"] = url
    import importlib

    import backend.config as cfg

    importlib.reload(cfg)
    import backend.database as dbmod

    importlib.reload(dbmod)
    from sqlalchemy import text

    from backend.services.kairos.persistence import advisory_unlock, try_advisory_lock

    q.put({"t": _ts(), "w": wid, "pid": os.getpid(), "event": "attempt"})
    got = try_advisory_lock(LOCK_KEY)
    q.put({"t": _ts(), "w": wid, "pid": os.getpid(), "event": "acquire", "got": got})
    if not got:
        return
    db = dbmod.SessionLocal()
    try:
        db.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS kairos_lock_probe (
                    cycle_id TEXT PRIMARY KEY,
                    worker INT NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                )
                """
            )
        )
        db.execute(
            text(
                "INSERT INTO kairos_lock_probe(cycle_id, worker) VALUES (:c, :w)"
            ),
            {"c": "2026-12-15T09:17", "w": wid},
        )
        db.commit()
        q.put({"t": _ts(), "w": wid, "pid": os.getpid(), "event": "inserted"})
        time.sleep(hold)
    except Exception as exc:
        db.rollback()
        q.put({"t": _ts(), "w": wid, "pid": os.getpid(), "event": "error", "err": str(exc)})
    finally:
        db.close()
        advisory_unlock(LOCK_KEY)
        q.put({"t": _ts(), "w": wid, "pid": os.getpid(), "event": "released"})


def main() -> int:
    url = os.environ.get("KAIROS_STAGING_DATABASE_URL") or os.environ.get("DATABASE_URL")
    if not url:
        print("FAIL: set KAIROS_STAGING_DATABASE_URL", file=sys.stderr)
        return 2
    os.environ["DATABASE_URL"] = url

    # Reset probe table
    import backend.database as dbmod
    from sqlalchemy import text

    db = dbmod.SessionLocal()
    db.execute(text("DROP TABLE IF EXISTS kairos_lock_probe"))
    db.commit()
    db.close()

    ctx = mp.get_context("spawn")
    q: mp.Queue = ctx.Queue()
    procs = [
        ctx.Process(target=worker, args=(url, 1, 0.5, q)),
        ctx.Process(target=worker, args=(url, 2, 0.5, q)),
    ]
    for p in procs:
        p.start()
        time.sleep(0.02)
    for p in procs:
        p.join(timeout=10)

    events = []
    while not q.empty():
        events.append(q.get())
    print("=== LOCK EVENTS ===")
    for e in sorted(events, key=lambda x: x["t"]):
        print(e)

    db = dbmod.SessionLocal()
    rows = db.execute(text("SELECT cycle_id, worker, created_at FROM kairos_lock_probe")).fetchall()
    db.close()
    print("=== PROBE ROWS ===", rows)

    got = [e for e in events if e.get("event") == "acquire" and e.get("got")]
    denied = [e for e in events if e.get("event") == "acquire" and not e.get("got")]
    ok = len(got) == 1 and len(denied) == 1 and len(rows) == 1
    print("RESULT", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
