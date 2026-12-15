"""APScheduler for TWCTO Kairos (IST, Mon–Fri, skipping NSE holidays).

Schedule:
  - 09:14:00 IST: Arm Upstox WS with Kairos NSE_FO FUT top-6 Bullish & Bearish priority (+ 09:14–09:30 lock).
  - 09:15:30 IST: Warm live LTPs during opening minute.
  - 09:16–09:44 IST every 1m at :03s: Evaluate completed 1m candles for Stage 2 signals + active trade stops.
  - 09:45:00 IST: Idempotent Daily Stage 2 Freeze (stop scanning & lock final candidate statuses).
  - 09:46–15:30 IST every 1m at :03s: Active trade exit monitor ONLY (Stage 2 scan remains frozen!).
  - Every 1m :20s watchdog: if past 09:45 and unfrozen → late freeze WITHOUT retrospective confirms.
  - 09:30:05 IST: Release exclusive WS restart lock.
  - 15:35:00 IST: Disarm Kairos WS provider keys after close.
"""

from __future__ import annotations

import logging
from datetime import datetime, time as dt_time
from typing import Any, Dict, Optional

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
_scheduler_meta: Dict[str, Any] = {
    "scheduler_running": False,
    "started_at": None,
    "start_error": None,
    "jobs": {},
}


def _within_session() -> bool:
    tt = datetime.now(IST).time()
    return dt_time(*MARKET_OPEN_HHMM, 0) <= tt <= dt_time(MARKET_CLOSE_HHMM[0], MARKET_CLOSE_HHMM[1], 30)


def _job_arm_0914() -> None:
    if should_skip_scheduled_market_jobs_ist():
        return
    try:
        from backend.services.kairos.service import arm_kairos_ws_tracked, sync_active_trades_cache

        sync_active_trades_cache()
        res = arm_kairos_ws_tracked(source="scheduler_0914")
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
        from backend.services.kairos.service import freeze_stage2_session, freeze_trigger_hint

        freeze_trigger_hint("scheduled")
        res = freeze_stage2_session(allow_rest_fallback=True, freeze_trigger="scheduled")
        logger.info("kairos 09:45 daily Stage 2 freeze: %s", res)
    except Exception:
        logger.exception("kairos 09:45 daily Stage 2 freeze failed")


def _job_1m_tick() -> None:
    if should_skip_scheduled_market_jobs_ist():
        return
    if not _within_session():
        return
    try:
        from backend.services.kairos.service import freeze_trigger_hint, run_1m_cycle

        freeze_trigger_hint("scheduler")
        run_1m_cycle(allow_rest_fallback=True)
    except Exception:
        logger.exception("kairos 1m cycle failed")


def _job_freeze_watchdog() -> None:
    """Backup: if past 09:45 and session still unfrozen, freeze without retrospective confirms."""
    if should_skip_scheduled_market_jobs_ist():
        return
    try:
        from backend.services.kairos.config import STAGE2_FREEZE_HHMM
        from backend.services.kairos.persistence import get_stage2_session
        from backend.services.kairos.service import _now_ist, _today_ist, freeze_stage2_session

        now = _now_ist()
        if (now.hour, now.minute) < (STAGE2_FREEZE_HHMM[0], STAGE2_FREEZE_HHMM[1]):
            return
        td = _today_ist()
        sess = get_stage2_session(td)
        if sess and sess.get("frozen"):
            return
        logger.error(
            "kairos freeze watchdog: session unfrozen after 09:45 at %s — recovering",
            now.isoformat(),
        )
        freeze_stage2_session(
            trade_date=td,
            now_ist=now,
            allow_rest_fallback=False,
            freeze_trigger="watchdog",
        )
    except Exception:
        logger.exception("kairos freeze watchdog failed")


def _job_cleanup_1535() -> None:
    if should_skip_scheduled_market_jobs_ist():
        return
    try:
        from backend.services.kairos.service import disarm_kairos_ws

        disarm_kairos_ws()
        logger.info("kairos 15:35 WS disarmed")
    except Exception:
        logger.exception("kairos 15:35 disarm failed")


def _refresh_job_meta() -> None:
    global _scheduler_meta
    jobs: Dict[str, Any] = {}
    if _scheduler is not None:
        for job in _scheduler.get_jobs():
            nxt = job.next_run_time
            jobs[job.id] = {
                "name": job.name,
                "next_run": nxt.isoformat() if nxt is not None else None,
            }
    _scheduler_meta["jobs"] = jobs
    _scheduler_meta["scheduler_running"] = bool(
        _scheduler is not None and getattr(_scheduler, "running", False)
    )


def get_scheduler_health() -> Dict[str, Any]:
    """Expose scheduler running state + next fire times for /status and dashboard ops."""
    _refresh_job_meta()
    jobs = _scheduler_meta.get("jobs") or {}
    return {
        "scheduler_running": bool(_scheduler_meta.get("scheduler_running")),
        "started_at": _scheduler_meta.get("started_at"),
        "start_error": _scheduler_meta.get("start_error"),
        "jobs": jobs,
        "next_1m_cycle": (jobs.get("kairos_1m_cycle") or {}).get("next_run"),
        "next_freeze": (jobs.get("kairos_stage2_freeze_0945") or {}).get("next_run"),
        "next_watchdog": (jobs.get("kairos_freeze_watchdog") or {}).get("next_run"),
    }


def start_kairos_scheduler() -> None:
    global _scheduler
    if _scheduler is not None and getattr(_scheduler, "running", False):
        _scheduler_meta["scheduler_running"] = True
        logger.info("TWCTO Kairos scheduler already running")
        return
    try:
        from backend.services.kairos.persistence import ensure_tables
        from backend.services.kairos.service import sync_active_trades_cache

        ensure_tables()
        sync_active_trades_cache()
    except Exception:
        logger.exception("kairos startup ensure_tables/cache sync failed")

    try:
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
            _job_freeze_watchdog,
            CronTrigger(
                day_of_week="mon-fri",
                hour="9-15",
                minute="*",
                second=20,
                timezone="Asia/Kolkata",
            ),
            id="kairos_freeze_watchdog",
            name="Kairos freeze watchdog (missed 09:45 recovery)",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            misfire_grace_time=60,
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
        _scheduler_meta["scheduler_running"] = True
        _scheduler_meta["started_at"] = datetime.now(IST).isoformat()
        _scheduler_meta["start_error"] = None
        _refresh_job_meta()
        logger.info(
            "TWCTO Kairos scheduler started (IST Mon–Fri, 09:45 daily freeze + watchdog enabled) jobs=%s",
            list(_scheduler_meta["jobs"].keys()),
        )
    except Exception as exc:
        _scheduler = None
        _scheduler_meta["scheduler_running"] = False
        _scheduler_meta["start_error"] = str(exc)
        logger.exception("TWCTO Kairos scheduler FAILED to start")
        raise


def stop_kairos_scheduler() -> None:
    global _scheduler
    if _scheduler is not None:
        try:
            _scheduler.shutdown(wait=False)
        except Exception:
            pass
        _scheduler = None
    _scheduler_meta["scheduler_running"] = False
