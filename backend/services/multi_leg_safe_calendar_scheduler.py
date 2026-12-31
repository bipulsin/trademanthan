"""Safe Calendar-NIFTY scheduler: 10:10 paper entry and auto square-off."""

from __future__ import annotations

import logging
from datetime import datetime, time as dtime, timedelta

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

from backend.services import multi_leg_options as mlo
from backend.services.multi_leg_safe_calendar import (
    SAFE_CALENDAR_CONFIG,
    is_trading_day,
    monitor_safe_calendar_exits,
    run_scheduled_paper_entry,
)

logger = logging.getLogger(__name__)

_scheduler: BackgroundScheduler | None = None


def _entry_window(now: datetime) -> bool:
    start_h, start_m = SAFE_CALENDAR_CONFIG["paper_entry"]
    end_h, end_m = SAFE_CALENDAR_CONFIG["paper_entry_retry_until"]
    clock = now.time().replace(tzinfo=None)
    return dtime(int(start_h), int(start_m)) <= clock <= dtime(int(end_h), int(end_m))


def _entry_tick(*, catch_up: bool = False) -> None:
    now = mlo.ist_now()
    if not is_trading_day(now.date()):
        return
    if not catch_up and not _entry_window(now):
        return
    if catch_up and not _entry_window(now):
        # After a restart, still place the day's paper trade until 10:30 IST.
        clock = now.time().replace(tzinfo=None)
        if clock < dtime(10, 10) or clock > dtime(10, 30):
            return
    try:
        out = run_scheduled_paper_entry(now)
        logger.info("safe calendar paper entry: %s", out.get("message"))
    except Exception:
        logger.exception("safe calendar paper entry failed")


def _monitor_tick() -> None:
    try:
        out = monitor_safe_calendar_exits()
        if out.get("closed") or out.get("skipped"):
            logger.info(
                "safe calendar exit monitor: closed=%s skipped=%s",
                out.get("closed"),
                out.get("skipped"),
            )
    except Exception:
        logger.exception("safe calendar exit monitor failed")


def _startup_tick() -> None:
    _entry_tick(catch_up=True)
    _monitor_tick()


def start_safe_calendar_scheduler() -> None:
    """10:10 IST paper entry, with quote retries until 10:20, and a 30s exit monitor."""
    global _scheduler
    if _scheduler is not None:
        return
    sch = BackgroundScheduler(timezone="Asia/Kolkata")
    for minute in (10, 12, 14, 16, 18, 20):
        sch.add_job(
            _entry_tick,
            CronTrigger(day_of_week="mon-fri", hour=10, minute=minute, timezone="Asia/Kolkata"),
            id=f"safe_calendar_entry_{minute}",
            replace_existing=True,
        )
    sch.add_job(
        _monitor_tick,
        IntervalTrigger(seconds=30, timezone="Asia/Kolkata"),
        id="safe_calendar_exit_monitor",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )
    sch.add_job(
        _monitor_tick,
        CronTrigger(day_of_week="mon-fri", hour=15, minute=15, timezone="Asia/Kolkata"),
        id="safe_calendar_square_off",
        replace_existing=True,
    )
    sch.add_job(
        _startup_tick,
        "date",
        run_date=datetime.now() + timedelta(seconds=25),
        id="safe_calendar_startup",
        replace_existing=True,
    )
    sch.start()
    _scheduler = sch
    logger.info(
        "Safe Calendar scheduler started (paper entry 10:10 IST, exit monitor every 30s, square-off 15:15 IST)"
    )


def stop_safe_calendar_scheduler() -> None:
    global _scheduler
    if _scheduler:
        try:
            _scheduler.shutdown(wait=False)
        finally:
            _scheduler = None
