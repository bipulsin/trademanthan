"""APScheduler for TWCTO Kairos (IST, Mon–Fri, skipping NSE holidays).

Schedule:
  - 09:14:00 IST: Arm Upstox WS with Kairos top priority (+ 09:14–09:30 lock).
  - 09:15:30 IST: Warm live LTPs during opening minute.
  - 09:16–15:30 IST every 1 minute at :03s: Evaluate closed 1m candle
    (09:15 closes at 09:16, 09:16 closes at 09:17, ...), update ARMED / READY BUY /
    READY SELL + hh:mm, refresh LTP & sector badges.
  - 09:30:05 IST: Release exclusive WS restart lock (Kairos stays at chunk 0 head).
  - 15:35:00 IST: Disarm Kairos WS provider keys after close.
"""

from __future__ import annotations

import logging
from datetime import datetime, time as dt_time

import pytz
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from backend.services.kairos.config import (
    MARKET_CLOSE_HHMM,
    MARKET_OPEN_HHMM,
    PRIORITY_LOCK_END_HHMM,
    PRIORITY_PROVIDER_NAME,
    WS_ARM_HHMM,
    WS_CLEANUP_HHMM,
)
from backend.services.market_holiday import should_skip_scheduled_market_jobs_ist

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")

_scheduler: BackgroundScheduler | None = None


def _within_session() -> bool:
    tt = datetime.now(IST).time()
    return dt_time(*MARKET_OPEN_HHMM, 0) <= tt <= dt_time(MARKET_CLOSE_HHMM[0], MARKET_CLOSE_HHMM[1], 30)


def _job_arm_0914() -> None:
    if should_skip_scheduled_market_jobs_ist():
        return
    try:
        from backend.services.kairos.service import arm_kairos_ws

        res = arm_kairos_ws()
        logger.info("kairos 09:14 WS arm: %s", res)
    except Exception:
        logger.exception("kairos 09:14 WS arm failed")


def _job_release_lock_0930() -> None:
    if should_skip_scheduled_market_jobs_ist():
        return
    try:
        from backend.services.upstox_market_feed import release_priority_ws_lock

        release_priority_ws_lock(PRIORITY_PROVIDER_NAME)
        logger.info("kairos 09:30 priority WS lock released (chunk-0 priority retained)")
    except Exception:
        logger.exception("kairos 09:30 release lock failed")


def _job_1m_tick() -> None:
    if should_skip_scheduled_market_jobs_ist():
        return
    if not _within_session():
        return
    try:
        from backend.services.kairos.service import run_1m_cycle

        run_1m_cycle(allow_rest_fallback=True)
    except Exception:
        logger.exception("kairos 1m cycle failed")


def _job_cleanup_1535() -> None:
    if should_skip_scheduled_market_jobs_ist():
        return
    try:
        from backend.services.kairos.service import disarm_kairos_ws

        disarm_kairos_ws()
        logger.info("kairos 15:35 WS disarmed")
    except Exception:
        logger.exception("kairos 15:35 disarm failed")


def start_kairos_scheduler() -> None:
    global _scheduler
    if _scheduler is not None:
        return
    try:
        from backend.services.kairos.persistence import ensure_tables

        ensure_tables()
    except Exception:
        logger.exception("kairos startup ensure_tables failed")

    sched = BackgroundScheduler(timezone="Asia/Kolkata")
    sched.add_job(
        _job_arm_0914,
        CronTrigger(
            day_of_week="mon-fri",
            hour=WS_ARM_HHMM[0],
            minute=WS_ARM_HHMM[1],
            second=0,
            timezone="Asia/Kolkata",
        ),
        id="kairos_ws_arm_0914",
        name="Kairos 09:14 priority WS arm",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=120,
    )
    sched.add_job(
        _job_1m_tick,
        CronTrigger(
            day_of_week="mon-fri",
            hour="9-15",
            minute="*",
            second=3,
            timezone="Asia/Kolkata",
        ),
        id="kairos_1m_tick",
        name="Kairos 1m momentum evaluation",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=45,
    )
    sched.add_job(
        _job_release_lock_0930,
        CronTrigger(
            day_of_week="mon-fri",
            hour=PRIORITY_LOCK_END_HHMM[0],
            minute=PRIORITY_LOCK_END_HHMM[1],
            second=5,
            timezone="Asia/Kolkata",
        ),
        id="kairos_ws_lock_release_0930",
        name="Kairos 09:30 priority WS lock release",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=120,
    )
    sched.add_job(
        _job_cleanup_1535,
        CronTrigger(
            day_of_week="mon-fri",
            hour=WS_CLEANUP_HHMM[0],
            minute=WS_CLEANUP_HHMM[1],
            second=0,
            timezone="Asia/Kolkata",
        ),
        id="kairos_ws_cleanup_1535",
        name="Kairos 15:35 WS disarm",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=120,
    )
    sched.start()
    _scheduler = sched
    logger.info("kairos scheduler started (09:14 priority WS arm, 1m momentum ticks)")

    # If container restarts mid-session with today's CSV already uploaded, re-arm WS.
    try:
        if not should_skip_scheduled_market_jobs_ist():
            tt = datetime.now(IST).time()
            if dt_time(*WS_ARM_HHMM, 0) <= tt <= dt_time(*MARKET_CLOSE_HHMM, 0):
                from backend.services.kairos.service import arm_kairos_ws

                arm_kairos_ws()
    except Exception:
        logger.debug("kairos startup mid-session WS arm skipped", exc_info=True)


def stop_kairos_scheduler() -> None:
    global _scheduler
    if _scheduler is None:
        return
    try:
        _scheduler.shutdown(wait=False)
    except Exception:
        logger.exception("kairos scheduler shutdown failed")
    _scheduler = None
