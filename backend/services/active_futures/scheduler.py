"""Active Futures: 09:00 session reset, LTP every 5m, 15m candle metrics on bar close."""

from __future__ import annotations

import logging
import threading
from datetime import datetime, time as dt_time

import pytz
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from backend.services.market_holiday import should_skip_scheduled_market_jobs_ist

logger = logging.getLogger(__name__)

IST = pytz.timezone("Asia/Kolkata")
_scheduler: BackgroundScheduler | None = None
_started = False
_start_lock = threading.Lock()


def _run_refresh(reason: str) -> None:
    from backend.services.active_futures.job import refresh_snapshot

    try:
        refresh_snapshot(reason=reason)
    except Exception:
        logger.exception("active_futures scheduled refresh failed reason=%s", reason)


def _session_open_reset() -> None:
    """09:00 IST trading-day cutover: compute fresh snapshot for today."""
    if should_skip_scheduled_market_jobs_ist():
        return
    _run_refresh("session-open-0900")


def _session_tick() -> None:
    if should_skip_scheduled_market_jobs_ist():
        return
    now = datetime.now(IST)
    if not (dt_time(9, 15) <= now.time() <= dt_time(15, 30)):
        return
    # 5m cadence keeps LTP/% fresh; 15m streak/RVOL resolve is cached per 15m bucket.
    _run_refresh("session-ltp")


def _after_close() -> None:
    if should_skip_scheduled_market_jobs_ist():
        return
    _run_refresh("after-close")


def _startup_fill() -> None:
    try:
        from backend.services.active_futures import persistence as dbp
        from backend.services.active_futures.job import (
            get_snapshot,
            refresh_snapshot,
            shows_today_session,
            _snapshot_usable,
        )

        dbp.ensure_tables()
        snap = dbp.load_snapshot()
        if snap and _snapshot_usable(snap):
            # Load into memory only — never overwrite a good prior-session cache
            # with overnight live quotes on container restart.
            get_snapshot(refresh_if_empty=False)
            return
        import time

        time.sleep(20)
        last_exc = None
        fill_reason = "startup" if shows_today_session() else "prior-session-startup"
        for attempt in range(4):
            try:
                refresh_snapshot(reason=fill_reason)
                return
            except Exception as exc:
                last_exc = exc
                logger.warning("active_futures startup fill attempt %s failed: %s", attempt + 1, exc)
                time.sleep(15 * (attempt + 1))
        if last_exc:
            raise last_exc
    except Exception:
        logger.exception("active_futures startup fill failed")


def start_active_futures_scheduler() -> None:
    global _scheduler, _started
    with _start_lock:
        if _started and _scheduler is not None:
            return
        sched = BackgroundScheduler(timezone="Asia/Kolkata")
        sched.add_job(
            _session_open_reset,
            CronTrigger(
                day_of_week="mon-fri",
                hour=9,
                minute=0,
                timezone="Asia/Kolkata",
            ),
            id="active_futures_session_open",
            name="Active Futures 09:00 session reset",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            misfire_grace_time=180,
        )
        sched.add_job(
            _session_tick,
            CronTrigger(
                day_of_week="mon-fri",
                hour="9-15",
                minute="0,5,10,15,20,25,30,35,40,45,50,55",
                timezone="Asia/Kolkata",
            ),
            id="active_futures_ltp",
            name="Active Futures LTP quotes (5m)",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            misfire_grace_time=90,
        )
        sched.add_job(
            _after_close,
            CronTrigger(
                day_of_week="mon-fri",
                hour=15,
                minute=35,
                timezone="Asia/Kolkata",
            ),
            id="active_futures_after_close",
            name="Active Futures after close",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            misfire_grace_time=300,
        )
        sched.start()
        _scheduler = sched
        _started = True
        threading.Thread(target=_startup_fill, daemon=True, name="active_futures_startup").start()
        logger.info(
            "active_futures scheduler started "
            "(09:00 reset + LTP 5m 09:15–15:30 IST; 15m streak/RVOL on bar close + 15:35 close)"
        )


def stop_active_futures_scheduler() -> None:
    global _scheduler, _started
    if _scheduler is None:
        _started = False
        return
    try:
        _scheduler.shutdown(wait=False)
    except Exception:
        logger.exception("active_futures scheduler shutdown failed")
    _scheduler = None
    _started = False
