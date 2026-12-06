"""APScheduler: fire shortly after each 5m candle close during market hours IST."""

from __future__ import annotations

import logging
from datetime import datetime, time as dt_time, timedelta

import pytz
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.date import DateTrigger

from backend.services.camarilla_edge.config import (
    MARKET_CLOSE_HHMM,
    MARKET_OPEN_HHMM,
    SCAN_DELAY_SEC,
    is_strategy_enabled,
)
from backend.services.market_holiday import should_skip_scheduled_market_jobs_ist

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")

_scheduler: BackgroundScheduler | None = None


def _now() -> datetime:
    return datetime.now(IST)


def _within_session(t: datetime | None = None) -> bool:
    now = t or _now()
    if now.tzinfo is None:
        now = IST.localize(now)
    else:
        now = now.astimezone(IST)
    open_h, open_m = MARKET_OPEN_HHMM
    close_h, close_m = MARKET_CLOSE_HHMM
    tt = now.time()
    return dt_time(open_h, open_m) <= tt <= dt_time(close_h, close_m)


def _schedule_delayed(job_id: str, name: str, fn, delay_sec: int) -> None:
    if _scheduler is None:
        return
    run_at = _now() + timedelta(seconds=max(0, int(delay_sec)))
    try:
        _scheduler.add_job(
            fn,
            DateTrigger(run_date=run_at, timezone="Asia/Kolkata"),
            id=job_id,
            name=name,
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            misfire_grace_time=120,
        )
    except Exception:
        logger.exception("camarilla_edge schedule delayed job failed id=%s", job_id)


def _on_5m_close_tick() -> None:
    if should_skip_scheduled_market_jobs_ist():
        return
    if not _within_session():
        return
    if not is_strategy_enabled():
        return
    _schedule_delayed(
        "camarilla_edge_scan_delayed",
        "Camarilla Edge 5m scan (delayed)",
        _run_scan,
        SCAN_DELAY_SEC,
    )


def _run_scan() -> None:
    try:
        from backend.services.camarilla_edge.scanner import run_scan

        run_scan(force=False)
    except Exception:
        logger.exception("camarilla_edge scheduled scan failed")


def start_camarilla_edge_scheduler() -> None:
    global _scheduler
    if _scheduler is not None:
        return
    try:
        from backend.services.camarilla_edge.persistence import ensure_tables
        from backend.services.camarilla_edge.master_setup import ensure_seed_if_empty

        ensure_tables()
        ensure_seed_if_empty()
    except Exception:
        logger.exception("camarilla_edge startup ensure failed")

    sched = BackgroundScheduler(timezone="Asia/Kolkata")
    # 5m closes: 09:20, 09:25, … 15:30 — cron every 5 min during session
    sched.add_job(
        _on_5m_close_tick,
        CronTrigger(
            day_of_week="mon-fri",
            hour="9-15",
            minute="0,5,10,15,20,25,30,35,40,45,50,55",
            timezone="Asia/Kolkata",
        ),
        id="camarilla_edge_5m_tick",
        name="Camarilla Edge 5m close tick",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
        misfire_grace_time=60,
    )
    sched.start()
    _scheduler = sched
    logger.info(
        "camarilla_edge scheduler started (disabled_by_default=%s)",
        not is_strategy_enabled(),
    )


def stop_camarilla_edge_scheduler() -> None:
    global _scheduler
    if _scheduler is None:
        return
    try:
        _scheduler.shutdown(wait=False)
    except Exception:
        logger.exception("camarilla_edge scheduler shutdown failed")
    _scheduler = None
