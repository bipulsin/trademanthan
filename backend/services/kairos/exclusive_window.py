"""Retired KAIROS exclusive market-data window.

C3/C4 now use REST 5-minute candles. Broker WS/API stay available to every
process. These helpers remain so dashboards and leftover callers cannot
re-enable exclusivity.
"""

from __future__ import annotations

import logging
import threading
import time as time_mod
from datetime import date, datetime
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

import pytz

from backend.services.kairos.config import (
    EXCLUSIVE_WINDOW_END_HHMM,
    EXCLUSIVE_WINDOW_START_HHMM,
    KAIROS_EXCLUSIVE_WINDOW_ENABLED,
    MAX_STAGE2_CANDIDATES_PER_SIDE,
    RESUME_BATCH_GAP_SEC,
    RESUME_MAX_CONCURRENT,
)

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")

OWNER = "kairos_exclusive_window"

# Jobs that MUST keep firing during 09:10–09:25. Never pause these.
EXEMPT_JOB_IDS: Tuple[str, ...] = (
    # KAIROS strategy + independent exit / freeze / WS arm
    "kairos_ws_arm_0914",
    "kairos_ws_unlock_0930",
    "kairos_stage2_freeze_0945",
    "kairos_1m_cycle",
    "kairos_freeze_watchdog",
    "kairos_exit_monitor",
    "kairos_ws_cleanup_1535",
    "kairos_exclusive_window_0910",
    "kairos_exclusive_resume_0925",
    # Health / pool / deadlock / safety
    "smart_future_pool_watchdog",
    "smart_future_health_check_9_0",
    "smart_future_health_check_9_30",
    "smart_future_entry_slip_monitor",
    # Feed supervision (must not restart the shared socket; owner serialises changes)
    "open_low_high_eq_silent_stall",
    "open_low_high_zero_tick_minute",
    "open_low_high_ws_check_0915",
    "open_low_high_ws_keepalive",
    "open_low_high_ws_zero_force_rest_0916",
    # Scheduler / token / heartbeat (safety)
    "tarang_heartbeat",
    "tarang_watchdog",
    "tarang_feed_health",
    "momentx_status_tick",
)

# Non-critical jobs known to compete for CPU, DB, REST budget, or WS during the window.
DEFER_JOB_IDS: Tuple[str, ...] = (
    "arbitrage_dailySetup_910",
    "arbitrage_dailySetup_920",
    "smart_future_premarket_watchlist",
    "smart_future_fin_sentiment_9_17",
    "smart_future_oi_heatmap_live",
    "smart_future_vwap_update_every5",
    "smart_future_index_price_check",
    "smart_future_index_price_9_15",
    "centralized_market_data_10m",
    "stock_next_ws_ltp_30m",
    "relative_strength_scanner_10m",
    "kavach_universe_vwap_scan_5m",
    "garuda_screener_10m",
    "kavach_expansion_watch_shadow",
    "daily_checklist_refresh_5m",
    "volume_mismatch_monitor_5m",
    "camarilla_edge_5m_tick",
    "momentx_15m_close",
    "momentx_5m_close",
    "momentx_ws_sync",
    "stock_option_ws_ltp_1m",
    "stock_option_contract_rollover_0912",
    "open_low_high_first_bar_0916",
    "open_low_high_phase_a_092010",
    "open_low_high_phase_a_0921",
    "open_low_high_phase_a_0922",
    "open_low_high_phase_a_0923",
    "open_low_high_phase_a_refill_0924",
    "open_low_high_coverage_alert_0921",
    "open_low_high_rest_canary_092005",
    "open_low_high_rest_canary_092030",
    "open_low_high_rest_canary_092100",
)

# Prefixes: any matching job id is exempt even if not listed above.
EXEMPT_PREFIXES: Tuple[str, ...] = (
    "kairos_",
    "smart_future_health_check_",
    "smart_future_pool_watchdog",
)

# Resume order: OLH catch-up first (time-sensitive morning scan), then market data,
# then scanners. Unknown deferred ids go in the last batch.
RESUME_BATCHES: Tuple[Tuple[str, Tuple[str, ...]], ...] = (
    (
        "olh_catchup",
        (
            "open_low_high_first_bar_0916",
            "open_low_high_phase_a_092010",
            "open_low_high_phase_a_0921",
            "open_low_high_phase_a_0922",
            "open_low_high_phase_a_0923",
            "open_low_high_phase_a_refill_0924",
            "open_low_high_coverage_alert_0921",
            "open_low_high_rest_canary_092005",
            "open_low_high_rest_canary_092030",
            "open_low_high_rest_canary_092100",
        ),
    ),
    (
        "market_data",
        (
            "centralized_market_data_10m",
            "smart_future_vwap_update_every5",
            "smart_future_index_price_check",
            "smart_future_index_price_9_15",
            "stock_next_ws_ltp_30m",
            "smart_future_oi_heatmap_live",
        ),
    ),
    (
        "setup_and_scanners",
        (
            "arbitrage_dailySetup_910",
            "arbitrage_dailySetup_920",
            "smart_future_premarket_watchlist",
            "smart_future_fin_sentiment_9_17",
            "relative_strength_scanner_10m",
            "kavach_universe_vwap_scan_5m",
            "garuda_screener_10m",
            "kavach_expansion_watch_shadow",
            "daily_checklist_refresh_5m",
            "volume_mismatch_monitor_5m",
            "camarilla_edge_5m_tick",
            "momentx_15m_close",
            "momentx_5m_close",
            "momentx_ws_sync",
            "stock_option_ws_ltp_1m",
            "stock_option_contract_rollover_0912",
        ),
    ),
)

_lock = threading.RLock()
_state: Dict[str, Any] = {
    "active": False,
    "started_at": None,
    "ended_at": None,
    "trade_date": None,
    "deferred": {},  # job_id -> {fn, args, kwargs, count, last_at}
    "exempt_runs": {},  # job_id -> count
    "deferred_runs_blocked": 0,
    "resume_in_progress": False,
    "resume_batches_done": [],
    "resume_jobs_run": [],
    "resume_max_concurrent": 0,
    "resume_concurrent": 0,
    "guards_installed": 0,
    "last_error": None,
}
_clock: Callable[[], datetime] = lambda: datetime.now(IST)
_sleep: Callable[[float], None] = time_mod.sleep
_wrapped_jobs: Dict[Tuple[int, str], Callable[..., Any]] = {}


def set_clock(fn: Optional[Callable[[], datetime]] = None) -> None:
    global _clock
    _clock = fn or (lambda: datetime.now(IST))


def set_sleep(fn: Optional[Callable[[float], None]] = None) -> None:
    global _sleep
    _sleep = fn or time_mod.sleep


def reset_for_tests() -> None:
    """Clear window state (unit tests only)."""
    with _lock:
        _state.update(
            {
                "active": False,
                "started_at": None,
                "ended_at": None,
                "trade_date": None,
                "deferred": {},
                "exempt_runs": {},
                "deferred_runs_blocked": 0,
                "resume_in_progress": False,
                "resume_batches_done": [],
                "resume_jobs_run": [],
                "resume_max_concurrent": 0,
                "resume_concurrent": 0,
                "guards_installed": 0,
                "last_error": None,
            }
        )
        _wrapped_jobs.clear()
    try:
        from backend.services.upstox_market_feed import end_exclusive_ws_window

        end_exclusive_ws_window(apply=False)
    except Exception:
        pass
    set_clock(None)
    set_sleep(None)


def _now() -> datetime:
    now = _clock()
    if now.tzinfo is None:
        return IST.localize(now)
    return now.astimezone(IST)


def window_bounds(d: date) -> Tuple[datetime, datetime]:
    start = IST.localize(
        datetime(d.year, d.month, d.day, EXCLUSIVE_WINDOW_START_HHMM[0], EXCLUSIVE_WINDOW_START_HHMM[1], 0)
    )
    end = IST.localize(
        datetime(d.year, d.month, d.day, EXCLUSIVE_WINDOW_END_HHMM[0], EXCLUSIVE_WINDOW_END_HHMM[1], 0)
    )
    return start, end


def in_exclusive_window(now: Optional[datetime] = None) -> bool:
    """Exclusive window is retired; broker WS/API stay shared."""
    return False


def is_active() -> bool:
    return False


def needs_resume(now: Optional[datetime] = None) -> bool:
    """Exclusive window is retired; leftover flags are released, never resumed as exclusive."""
    return False


def seconds_until_window_end(now: Optional[datetime] = None) -> Optional[float]:
    now = now or _now()
    if now.tzinfo is None:
        now = IST.localize(now)
    else:
        now = now.astimezone(IST)
    _, end = window_bounds(now.date())
    if now >= end:
        return 0.0
    if now < window_bounds(now.date())[0]:
        return None
    return max(0.0, (end - now).total_seconds())


def is_exempt_job(job_id: str) -> bool:
    jid = str(job_id or "")
    if jid in EXEMPT_JOB_IDS:
        return True
    return any(jid.startswith(p) for p in EXEMPT_PREFIXES)


def is_defer_job(job_id: str) -> bool:
    jid = str(job_id or "")
    if is_exempt_job(jid):
        return False
    if jid in DEFER_JOB_IDS:
        return True
    # Unknown jobs that fire in-window are treated as non-critical (safe default).
    return True


def should_defer_job(job_id: str, now: Optional[datetime] = None) -> bool:
    return False


def record_exempt_run(job_id: str) -> None:
    with _lock:
        counts = _state["exempt_runs"]
        counts[job_id] = int(counts.get(job_id) or 0) + 1


def record_deferred(
    job_id: str,
    fn: Optional[Callable[..., Any]] = None,
    args: Tuple[Any, ...] = (),
    kwargs: Optional[Dict[str, Any]] = None,
) -> None:
    with _lock:
        slot = _state["deferred"].get(job_id) or {
            "job_id": job_id,
            "fn": fn,
            "args": args,
            "kwargs": dict(kwargs or {}),
            "count": 0,
            "last_at": None,
        }
        if fn is not None:
            slot["fn"] = fn
            slot["args"] = args
            slot["kwargs"] = dict(kwargs or {})
        slot["count"] = int(slot.get("count") or 0) + 1
        slot["last_at"] = _now().isoformat()
        _state["deferred"][job_id] = slot
        _state["deferred_runs_blocked"] = int(_state["deferred_runs_blocked"] or 0) + 1
    logger.info("kairos exclusive window: deferred job %s (coalesced count=%s)", job_id, slot["count"])


def wrap_callable(job_id: str, fn: Callable[..., Any]) -> Callable[..., Any]:
    if getattr(fn, "_kairos_exclusive_wrapped", False):
        return fn

    def _wrapped(*args: Any, **kwargs: Any) -> Any:
        if should_defer_job(job_id):
            orig = getattr(fn, "_kairos_exclusive_orig", fn)
            record_deferred(job_id, orig, args, kwargs)
            return {"deferred": True, "job_id": job_id, "reason": "kairos_exclusive_window"}
        if is_active() or in_exclusive_window():
            record_exempt_run(job_id)
        return fn(*args, **kwargs)

    _wrapped._kairos_exclusive_wrapped = True  # type: ignore[attr-defined]
    _wrapped._kairos_exclusive_orig = fn  # type: ignore[attr-defined]
    _wrapped.__name__ = getattr(fn, "__name__", "wrapped_job")
    return _wrapped


def install_job_guards(schedulers: Optional[Sequence[Any]] = None) -> Dict[str, Any]:
    """Exclusive job deferral is retired. Jobs run on the shared scheduler."""
    return {"wrapped": 0, "errors": [], "schedulers": 0, "disabled": True}
    wrapped = 0  # unreachable leftover kept out of the live path
    errors: List[str] = []
    scheds = list(schedulers) if schedulers is not None else _collect_app_schedulers()
    for sched in scheds:
        if sched is None:
            continue
        try:
            jobs = list(sched.get_jobs())
        except Exception as exc:
            errors.append(str(exc))
            continue
        for job in jobs:
            jid = str(getattr(job, "id", "") or "")
            if not jid:
                continue
            orig = getattr(job, "func", None)
            if orig is None:
                continue
            if getattr(orig, "_kairos_exclusive_wrapped", False):
                continue
            wrapped_fn = wrap_callable(jid, orig)
            try:
                sched.modify_job(jid, func=wrapped_fn)
                _wrapped_jobs[(id(sched), jid)] = orig
                wrapped += 1
            except Exception as exc:
                errors.append(f"{jid}: {exc}")
    with _lock:
        _state["guards_installed"] = int(_state.get("guards_installed") or 0) + wrapped
    logger.info("kairos exclusive window: wrapped %s scheduler jobs", wrapped)
    return {"wrapped": wrapped, "errors": errors, "schedulers": len(scheds)}


def _collect_app_schedulers() -> List[Any]:
    out: List[Any] = []

    def _add(obj: Any) -> None:
        if obj is not None and obj not in out:
            out.append(obj)

    try:
        from backend.services.smart_future_algo import smart_future_algo_scheduler

        _add(getattr(smart_future_algo_scheduler, "scheduler", None))
    except Exception:
        pass
    for mod_name, attr in (
        ("backend.services.kairos.scheduler", "_scheduler"),
        ("backend.services.open_low_high.scheduler", "_scheduler"),
        ("backend.services.camarilla_edge.scheduler", "_scheduler"),
        ("backend.services.stock_option_scheduler", "_scheduler"),
        ("backend.services.momentx.scheduler", "_scheduler"),
        ("backend.services.commodities_div.scheduler", "_scheduler"),
        ("backend.services.arbitrage_daily_setup_scheduler", None),
        ("backend.services.tarang.scheduler", "_scheduler"),
    ):
        try:
            mod = __import__(mod_name, fromlist=["*"])
            if attr:
                _add(getattr(mod, attr, None))
            else:
                inst = getattr(mod, "arbitrage_daily_setup_scheduler", None) or getattr(
                    mod, "_scheduler_instance", None
                )
                if inst is not None:
                    _add(getattr(inst, "scheduler", inst))
        except Exception:
            pass
    return out


def begin_exclusive_window(*, now: Optional[datetime] = None, arm_ws: bool = True) -> Dict[str, Any]:
    """Exclusive window is retired. Never lock broker WS/API or defer other jobs."""
    release_shared_market_data()
    return {
        "ok": True,
        "already": True,
        "active": False,
        "disabled": True,
        "started_at": None,
        "ws": {"ok": True, "exclusive": False},
        "arm": {},
        "deferred_jobs": [],
    }
    now = now or _now()
    if now.tzinfo is None:
        now = IST.localize(now)
    else:
        now = now.astimezone(IST)
    with _lock:
        already = bool(_state["active"])
        _state["active"] = True
        _state["started_at"] = _state["started_at"] or now.isoformat()
        _state["trade_date"] = now.date().isoformat()
        _state["ended_at"] = None
    install_job_guards()
    ws_info: Dict[str, Any] = {}
    try:
        from backend.services.upstox_market_feed import begin_exclusive_ws_window

        ws_info = begin_exclusive_ws_window(owner=OWNER)
    except Exception as exc:
        logger.exception("kairos exclusive window: WS begin failed")
        ws_info = {"ok": False, "error": str(exc)}
    arm: Dict[str, Any] = {}
    if arm_ws:
        try:
            from backend.services.kairos.service import arm_kairos_ws_tracked

            arm = arm_kairos_ws_tracked(source="exclusive_window_0910")
        except Exception as exc:
            logger.debug("kairos exclusive window: WS arm skipped (%s)", exc)
            arm = {"ok": False, "error": str(exc)}
    logger.info(
        "kairos exclusive window STARTED already=%s ws=%s arm_keys=%s",
        already,
        ws_info.get("universe_keys"),
        arm.get("keys"),
    )
    return {
        "ok": True,
        "already": already,
        "active": True,
        "started_at": _state["started_at"],
        "ws": ws_info,
        "arm": arm,
        "deferred_jobs": deferred_job_ids(),
    }


def end_exclusive_window(
    *,
    now: Optional[datetime] = None,
    resume: bool = True,
    stagger: bool = True,
) -> Dict[str, Any]:
    """Release any leftover exclusive WS flag. Jobs already ran on the shared scheduler."""
    release_shared_market_data()
    return {"ok": True, "active": False, "disabled": True, "ended_at": _now().isoformat(), "ws": {"ok": True}, "resume": {"skipped": True}}
    now = now or _now()
    if now.tzinfo is None:
        now = IST.localize(now)
    else:
        now = now.astimezone(IST)
    ws_info: Dict[str, Any] = {}
    try:
        from backend.services.upstox_market_feed import end_exclusive_ws_window

        ws_info = end_exclusive_ws_window(apply=True)
    except Exception as exc:
        logger.exception("kairos exclusive window: WS end failed")
        ws_info = {"ok": False, "error": str(exc)}
    resume_info: Dict[str, Any] = {"skipped": True}
    if resume:
        resume_info = resume_deferred_jobs(stagger=stagger)
    with _lock:
        _state["active"] = False
        _state["ended_at"] = now.isoformat()
    logger.info("kairos exclusive window ENDED resume=%s", resume_info.get("jobs_run"))
    return {"ok": True, "active": False, "ended_at": now.isoformat(), "ws": ws_info, "resume": resume_info}


def deferred_job_ids() -> List[str]:
    with _lock:
        return sorted(_state["deferred"].keys())


def _resume_order(job_ids: Iterable[str]) -> List[List[str]]:
    remaining = set(job_ids)
    batches: List[List[str]] = []
    for _name, members in RESUME_BATCHES:
        batch = [jid for jid in members if jid in remaining]
        for jid in batch:
            remaining.discard(jid)
        if batch:
            batches.append(batch)
    leftover = sorted(remaining)
    if leftover:
        batches.append(leftover)
    return batches


def resume_deferred_jobs(*, stagger: bool = True) -> Dict[str, Any]:
    """Run each deferred job once, serially, in staggered batches. No backlog storm."""
    with _lock:
        if _state["resume_in_progress"]:
            return {"ok": False, "reason": "resume_already_running"}
        _state["resume_in_progress"] = True
        pending = dict(_state["deferred"])
        _state["deferred"] = {}
        _state["resume_batches_done"] = []
        _state["resume_jobs_run"] = []
        _state["resume_concurrent"] = 0
        _state["resume_max_concurrent"] = 0
    ran: List[str] = []
    errors: List[str] = []
    batches = _resume_order(pending.keys())
    try:
        for bi, batch in enumerate(batches):
            if stagger and bi > 0:
                _sleep(float(RESUME_BATCH_GAP_SEC))
            for jid in batch:
                slot = pending.get(jid) or {}
                fn = slot.get("fn")
                with _lock:
                    _state["resume_concurrent"] = int(_state["resume_concurrent"] or 0) + 1
                    _state["resume_max_concurrent"] = max(
                        int(_state["resume_max_concurrent"] or 0),
                        int(_state["resume_concurrent"] or 0),
                    )
                try:
                    if callable(fn):
                        fn(*(slot.get("args") or ()), **(slot.get("kwargs") or {}))
                    ran.append(jid)
                except Exception as exc:
                    errors.append(f"{jid}: {exc}")
                    logger.exception("kairos exclusive resume failed job=%s", jid)
                finally:
                    with _lock:
                        _state["resume_concurrent"] = max(0, int(_state["resume_concurrent"] or 0) - 1)
                if stagger:
                    _sleep(0.05)
            with _lock:
                _state["resume_batches_done"].append({"batch": bi, "jobs": list(batch)})
    finally:
        with _lock:
            _state["resume_in_progress"] = False
            _state["resume_jobs_run"] = list(ran)
    max_conc = 0
    with _lock:
        max_conc = int(_state["resume_max_concurrent"] or 0)
    storm = max_conc > int(RESUME_MAX_CONCURRENT)
    return {
        "ok": not errors and not storm,
        "jobs_run": ran,
        "errors": errors,
        "batches": len(batches),
        "max_concurrent": max_conc,
        "backlog_storm": storm,
        "coalesced": {jid: int((pending.get(jid) or {}).get("count") or 0) for jid in pending},
    }


def snapshot(now: Optional[datetime] = None) -> Dict[str, Any]:
    """Dashboard / ops payload for the exclusive window."""
    now = now or _now()
    if now.tzinfo is None:
        now = IST.localize(now)
    else:
        now = now.astimezone(IST)
    active = False
    deferred = []
    with _lock:
        for jid, slot in sorted((_state.get("deferred") or {}).items()):
            deferred.append(
                {
                    "job_id": jid,
                    "count": int(slot.get("count") or 0),
                    "last_at": slot.get("last_at"),
                }
            )
        exempt_runs = dict(_state.get("exempt_runs") or {})
        resume_max = int(_state.get("resume_max_concurrent") or 0)
        blocked = int(_state.get("deferred_runs_blocked") or 0)
        started = _state.get("started_at")
        ended = _state.get("ended_at")
        resume_jobs = list(_state.get("resume_jobs_run") or [])
    feed: Dict[str, Any] = {}
    write_path: Dict[str, Any] = {}
    contention: Dict[str, Any] = {}
    try:
        from backend.services.upstox_market_feed import exclusive_ws_status, feed_metrics, write_path_metrics

        feed = exclusive_ws_status()
        fm = feed_metrics()
        write_path = write_path_metrics()
        writer = (write_path.get("writer") or {}) if isinstance(write_path, dict) else {}
        contention = {
            "feed_threads_alive": fm.get("feed_threads_alive"),
            "full_restarts": fm.get("full_restarts"),
            "incremental_resubscribes": fm.get("incremental_resubscribes"),
            "writer_alive": writer.get("writer_alive"),
            "writer_threads": writer.get("writer_threads"),
            "pending_writes": writer.get("pending"),
            "duplicate_writer_start_blocked": (writer.get("counters") or {}).get(
                "duplicate_writer_start_blocked"
            ),
        }
        latency = {
            "frame_ingest_ms_p50": fm.get("frame_ingest_ms_p50"),
            "frame_ingest_ms_p95": fm.get("frame_ingest_ms_p95"),
            "exchange_to_ingest_latency_sec_p50": fm.get("exchange_to_ingest_latency_sec_p50"),
            "exchange_to_ingest_latency_sec_p95": fm.get("exchange_to_ingest_latency_sec_p95"),
            "last_frame_ingest_ms": fm.get("last_frame_ingest_ms"),
        }
        rates = {
            "upserts_per_sec_60s": writer.get("upserts_per_sec_60s"),
            "commits_per_sec_60s": writer.get("commits_per_sec_60s"),
        }
    except Exception as exc:
        latency = {}
        rates = {}
        contention = {"error": str(exc)}
    tte = seconds_until_window_end(now)
    return {
        "active": active,
        "owner": OWNER,
        "window": "09:10-09:25 IST",
        "started_at": started,
        "ended_at": ended,
        "seconds_to_0925": None if tte is None else round(tte, 1),
        "max_per_side": MAX_STAGE2_CANDIDATES_PER_SIDE,
        "deferred_jobs": deferred,
        "deferred_count": len(deferred),
        "deferred_runs_blocked": blocked,
        "exempt_runs": exempt_runs,
        "resume_jobs_run": resume_jobs,
        "resume_max_concurrent": resume_max,
        "feed": feed,
        "feed_latency": latency,
        "write_commit_rates": rates,
        "contention": contention,
        "exempt_job_ids": list(EXEMPT_JOB_IDS),
        "defer_job_ids": list(DEFER_JOB_IDS),
    }


def release_shared_market_data() -> Dict[str, Any]:
    """Clear leftover exclusive WS ownership and Kairos priority lock, if any."""
    out: Dict[str, Any] = {"ok": True}
    try:
        from backend.services.upstox_market_feed import (
            end_exclusive_ws_window,
            exclusive_ws_active,
            release_priority_ws_lock,
        )
        from backend.services.kairos.config import PRIORITY_PROVIDER_NAME

        if exclusive_ws_active():
            out["ws"] = end_exclusive_ws_window(apply=True)
        else:
            out["ws"] = {"ok": True, "was_active": False}
        release_priority_ws_lock(PRIORITY_PROVIDER_NAME)
        out["priority_lock_released"] = True
    except Exception as exc:
        out["ok"] = False
        out["error"] = str(exc)
        logger.exception("kairos release_shared_market_data failed")
    with _lock:
        _state["active"] = False
    return out


def job_lists() -> Dict[str, List[str]]:
    return {
        "exempt": list(EXEMPT_JOB_IDS),
        "defer": [],
        "exclusive_enabled": bool(KAIROS_EXCLUSIVE_WINDOW_ENABLED),
    }
