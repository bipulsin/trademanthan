#!/usr/bin/env python3
"""Kill a worker while holding a PG advisory lock; peer must acquire after session death."""

from __future__ import annotations

import multiprocessing as mp
import os
import signal
import sys
import time


def holder(url: str, lock_key: int, q: mp.Queue) -> None:
    os.environ["DATABASE_URL"] = url
    import importlib

    import backend.config as cfg

    importlib.reload(cfg)
    import backend.database as dbmod

    importlib.reload(dbmod)
    from backend.services.kairos.persistence import try_advisory_lock

    got = try_advisory_lock(lock_key)
    q.put(("held", got, os.getpid()))
    time.sleep(60)


def main() -> int:
    url = os.environ.get("KAIROS_STAGING_DATABASE_URL") or os.environ.get("DATABASE_URL")
    if not url:
        print("FAIL missing URL")
        return 2
    os.environ["DATABASE_URL"] = url
    lock_key = 81452001

    import importlib

    import backend.config as cfg

    importlib.reload(cfg)
    import backend.database as dbmod

    importlib.reload(dbmod)
    from backend.services.kairos.persistence import advisory_unlock, try_advisory_lock

    ctx = mp.get_context("spawn")
    q: mp.Queue = ctx.Queue()
    p = ctx.Process(target=holder, args=(url, lock_key, q))
    p.start()
    msg = q.get(timeout=15)
    print("holder", msg)
    assert msg[1] is True
    assert try_advisory_lock(lock_key) is False
    print("peer_blocked_while_holder_alive PASS")
    os.kill(msg[2], signal.SIGKILL)
    p.join(timeout=5)
    time.sleep(0.5)
    got2 = try_advisory_lock(lock_key)
    print("after_crash_acquire", got2)
    assert got2 is True
    advisory_unlock(lock_key)
    print("CRASH_RELEASE_PASS")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
