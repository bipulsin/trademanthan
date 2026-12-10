"""APScheduler for TWCTO Kairos (IST, Mon–Fri, skipping NSE holidays).

Schedule:
  - 09:14:00 IST: Arm Upstox WS with Kairos NSE_FO FUT top-6 Bullish & Bearish priority (+ 09:14–09:30 lock).
  - 09:15:30 IST: Warm live LTPs during opening minute.
  - 09:16–09:44 IST every 1m at :03s: Evaluate completed 1m candles for Stage 2 signals + active trade stops.
  - 09:45:00 IST: Idempotent Daily Stage 2 Freeze (stop scanning & lock final candidate statuses).
  - 09:46–15:30 IST every 1m at :03s: Active trade exit monitor ONLY (Stage 2 scan remains frozen!).
  - 09:30:05 IST: Release exclusive WS restart lock.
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
    STAGE2_FREEZE_HHMM,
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
        from backend.services.kairos.service import arm_kairos_ws, sync_active_trades_cache

        sync_active_trades_cache()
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


def _job_freeze_0945() -> None:
    if should_skip_scheduled_market_jobs_ist():
        return
    try:
        from backend.services.kairos.service import freeze_stage2_session

        res = freeze_stage2_session(allow_rest_fallback=True)
        logger.info("kairos 09:45 daily Stage 2 freeze: %s", res)
    except Exception:
        logger.exception("kairos 09:45 daily Stage 2 freeze failed")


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
        from backend.services.kairos.service import sync_active_trades_cache

        ensure_tables()
        sync_active_trades_cache()
    except Exception:
        logger.exception("kairos startup ensure_tables/cache sync failed")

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
        _job_release_lock_0930,
        CronTrigger(
            day_of_week="mon-fri",
            hour=PRIORITY_LOCK_END_HHMM[0],
            minute=PRIORITY_LOCK_END_HHMM[1],
            second=5,
            timezone="Asia/Kolkata",
        ),
        id="kairos_ws_unlock_0930",
        name="Kairos 09:30 release WS lock",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=120,
    )
    sched.add_job(
        _job_freeze_0945,
        CronTrigger(
            day_of_week="mon-fri",
            hour=STAGE2_FREEZE_HHMM[0],
            minute=STAGE2_FREEZE_HHMM[1],
            second=2,
            timezone="Asia/Kolkata",
        ),
        id="kairos_stage2_freeze_0945",
        name="Kairos 09:45 daily Stage 2 freeze",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=300,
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
        id="kairos_1m_cycle",
        name="Kairos 1m Stage 2 & active trade monitor",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=45,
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
        misfire_grace_time=300,
    )
    sched.start()
    _scheduler = sched
    logger.info("TWCTO Kairos scheduler started (IST Mon–Fri, 09:45 daily freeze enabled)")


def stop_kairos_scheduler() -> None:
    global _scheduler
    if _scheduler is not None:
        try:
            _scheduler.shutdown(wait=False)
        except Exception:
            pass
        _scheduler = None
