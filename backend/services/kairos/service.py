"""Core orchestration for TWCTO Kairos Stage 2 (NSE_FO Futures, top-10/side limit, 09:45 freeze, monotonic exit monitor).

Stage 1 (CSV parsing, pre-open filtering, ranking) is untouched and never modified here.
"""

from __future__ import annotations

import hashlib
import logging
import threading
import time as time_mod
import uuid
from datetime import date, datetime, time as dt_time, timedelta
from typing import Any, Dict, Iterable, List, Optional, Tuple

import pytz
from sqlalchemy import text

from backend.config import settings
from backend.database import SessionLocal
from backend.services.kairos.config import (
    BIAS_BEARISH,
    BIAS_BULLISH,
    CYCLE_EVAL_BUDGET_SEC,
    FREEZE_FINAL_EVAL_BUDGET_SEC,
    FREEZE_MAX_SYMBOLS,
    FREEZE_ON_TIME_GRACE_SEC,
    FREEZE_PENDING_FROM_HHMM,
    FREEZE_STUCK_SEC,
    MARKET_OPEN_HHMM,
    MAX_STAGE2_CANDIDATES_PER_SIDE,
    OPEN_STRENGTH_NONE,
    OPEN_STRENGTH_OPEN_EQ_HIGH,
    OPEN_STRENGTH_OPEN_EQ_LOW,
    PG_LOCK_KAIROS_1M_CYCLE,
    PRIORITY_LOCK_END_HHMM,
    PRIORITY_PROVIDER_NAME,
    S2_AWAITING_STATES,
    S2_CONFIRMED_BUY,
    S2_CONFIRMED_SELL,
    S2_CONFIRMED_STATES,
    S2_DATA_INCOMPLETE,
    S2_DROPPED_CONFIRMATION_3,
    S2_DROPPED_CONFIRMATION_4,
    S2_PREOPEN_QUALIFIED,
    S2_TERMINAL_REJECT_STATES,
    STAGE2_FREEZE_HHMM,
    TRADE_STATUS_ACTIVE,
    TRADE_STATUS_STOP_BREACHED,
    TRADE_TYPE_ACTUAL,
    TRADE_TYPE_PAPER,
    UPLOAD_OUTCOME_IDEMPOTENT,
    freeze_lock_key,
    kairos_auto_broker_orders_enabled,
)
from backend.services.kairos.csv_processor import parse_preopen_csv
from backend.services.kairos.ops_log import ops_event, redact
from backend.services.kairos.engine import (
    _normalize_closed_1m_bars,
    compute_ema_series,
    compute_monotonic_stop,
    evaluate_stage2,
    evaluate_trade_intrabar_tick,
    next_reserve_candidates,
    occupies_stage2_display_slot,
    rank_stage1_candidates,
    select_stage2_candidates_from_rows,
    update_trade_on_completed_bar,
)
from backend.services.kairos.persistence import (
    KairosUploadConflict,
    advisory_lock_status,
    advisory_unlock,
    assign_stage1_ranks,
    close_kairos_trade,
    create_kairos_trade,
    ensure_tables,
    find_active_upload_by_hash,
    get_kairos_trade,
    get_latest_trade_date,
    get_latest_upload,
    get_stage2_session,
    inspect_stage1_upload_state,
    list_kairos_trades,
    list_qualified_trade_log,
    list_stage2_events,
    list_stocks_for_date,
    mark_stage2_freeze_status,
    mark_stage2_selection,
    persist_stage1_upload,
    persist_stage2_freeze,
    promote_stage2_candidate,
    record_stage2_events,
    stage2_has_started,
    try_advisory_lock,
    update_kairos_trade_state,
    update_stock_live_states,
    upsert_stage2_session,
)

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")

_cycle_lock = threading.Lock()
_last_cycle: Dict[str, Any] = {
    "at": None,
    "started_at": None,
    "ended_at": None,
    "duration_ms": None,
    "ok": None,
    "error": None,
    "evaluated": 0,
    "rest_fallbacks": 0,
    "missing_official_0915": 0,
    "status": None,
}
_last_ws_arm: Dict[str, Any] = {
    "at": None,
    "ok": None,
    "keys": 0,
    "priority_lock": False,
    "status": "NOT_ARMED",  # NOT_ARMED | PENDING | IN_PROGRESS | OK | FAILED
    "error": None,
    "trade_date": None,
    "source": None,
    "request_id": None,
    "started_at": None,
    "duration_ms": None,
    "attempts": 0,
}
# Serialises operator/upload-triggered WS arms so retries never overlap.
_ws_arm_lock = threading.Lock()
_last_freeze_attempt: Dict[str, Any] = {
    "at": None,
    "ok": None,
    "trigger": None,
    "on_time": None,
    "error": None,
}

# In-process freeze runs by trade date (live vs stuck detection for the watchdog).
_FREEZE_RUNS: Dict[str, Dict[str, Any]] = {}
_FREEZE_RUNS_LOCK = threading.Lock()

# Independent exit monitor: never shares the freeze lock or the 1m cycle lock.
_exit_monitor_lock = threading.Lock()
_last_exit_monitor: Dict[str, Any] = {
    "at": None,
    "ok": None,
    "source": None,
    "duration_ms": None,
    "active_trades": 0,
    "breached": 0,
    "runs": 0,
    "skipped_busy": 0,
    "error": None,
}

# In-memory cache of ACTIVE trades indexed by normalized fut_instrument_key for sub-second intrabar checks.
_ACTIVE_TRADES_LOCK = threading.Lock()
_ACTIVE_TRADES_BY_IK: Dict[str, List[Dict[str, Any]]] = {}
_ACTIVE_TRADES_LOADED_DATE: Optional[date] = None
_ACTIVE_TRADES_RETRY_AFTER_MONO = 0.0


def _now_ist() -> datetime:
    return datetime.now(IST)


def _today_ist() -> date:
    return _now_ist().date()


def _normalize_ik(raw: Optional[str]) -> Optional[str]:
    s = str(raw or "").strip().replace(":", "|")
    return s or None


def _is_at_or_past_freeze_cutoff(session_date: date, now_ist: datetime) -> bool:
    """True when ``now_ist`` has reached or passed 09:45:00 IST for ``session_date``."""
    cutoff = IST.localize(
        datetime(
            session_date.year,
            session_date.month,
            session_date.day,
            STAGE2_FREEZE_HHMM[0],
            STAGE2_FREEZE_HHMM[1],
            0,
        )
    )
    return now_ist >= cutoff


def _upstox_service():
    from backend.services.upstox_service import UpstoxService

    ux = UpstoxService(settings.UPSTOX_API_KEY, settings.UPSTOX_API_SECRET)
    try:
        ux.reload_token_from_storage()
    except Exception:
        pass
    return ux


def resolve_equity_keys(symbols: Iterable[str]) -> Dict[str, Optional[str]]:
    """Resolve NSE equity Upstox instrument keys (preserved for Stage 1 compatibility)."""
    uniq = sorted({str(s or "").strip().upper() for s in symbols if str(s or "").strip()})
    if not uniq:
        return {}
    out: Dict[str, Optional[str]] = {}
    try:
        db = SessionLocal()
        try:
            rows = db.execute(
                text(
                    """
                    SELECT UPPER(TRIM(stock)) AS sym, TRIM(stock_instrument_key) AS ik
                    FROM arbitrage_master
                    WHERE UPPER(TRIM(stock)) = ANY(:syms)
                      AND stock_instrument_key IS NOT NULL
                      AND TRIM(stock_instrument_key) <> ''
                    """
                ),
                {"syms": uniq},
            ).mappings().all()
            for r in rows:
                ik = _normalize_ik(r.get("ik"))
                if ik and ik.upper().startswith("NSE_EQ|"):
                    out[str(r["sym"]).upper()] = ik
        finally:
            db.close()
    except Exception:
        logger.debug("kairos arbitrage_master eq lookup skipped", exc_info=True)

    missing = [s for s in uniq if s not in out]
    if missing:
        ux = _upstox_service()
        for sym in missing:
            try:
                ik = _normalize_ik(ux.get_instrument_key(sym))
                out[sym] = ik if (ik and "|" in ik) else None
            except Exception:
                out[sym] = None
    return out


def resolve_futures_contracts(symbols: Iterable[str]) -> Dict[str, Dict[str, Any]]:
    """Resolve active near-month NSE_FO FUT contracts for NSE F&O symbols."""
    from backend.services.chart_instrument_resolver import resolve_chart_instrument

    uniq = sorted({str(s or "").strip().upper() for s in symbols if str(s or "").strip()})
    out: Dict[str, Dict[str, Any]] = {}
    for sym in uniq:
        try:
            meta = resolve_chart_instrument(sym, "FUT", exchange="NSE")
            ik = _normalize_ik(meta.get("instrument_key"))
            if ik and ik.upper().startswith("NSE_FO|"):
                out[sym] = {
                    "fut_instrument_key": ik,
                    "fut_symbol": meta.get("display_symbol") or f"{sym} FUT",
                    "lot_size": meta.get("lot_size"),
                }
        except Exception:
            logger.debug("kairos FUT resolution skipped for %s (not an active NSE_FO FUT)", sym)
    return out


def sector_badges_for_symbols(symbols: Iterable[str]) -> Dict[str, Dict[str, Optional[str]]]:
    """Return {SYMBOL: {sector_badge: 'S1'..'S3'|'W1'..'W3', sector_label: '...'}}."""
    uniq = sorted({str(s or "").strip().upper() for s in symbols if str(s or "").strip()})
    if not uniq:
        return {}
    try:
        from backend.services.momentx.sector_badges import _sector_rank_maps
        from backend.services.sector_movers import nifty_sector_label_for_nse_equity

        gmap, lmap = _sector_rank_maps(top_n=3)
    except Exception:
        logger.debug("kairos sector rank lookup failed", exc_info=True)
        return {}

    if not gmap and not lmap:
        return {}

    out: Dict[str, Dict[str, Optional[str]]] = {}
    for sym in uniq:
        try:
            lbl = nifty_sector_label_for_nse_equity(sym)
        except Exception:
            lbl = None
        if not lbl:
            continue
        badge = gmap.get(lbl) or lmap.get(lbl)
        if badge:
            out[sym] = {"sector_badge": badge, "sector_label": lbl}
    return out


def _priority_lock_seconds(now: datetime) -> float:
    """Kairos never takes an exclusive WS/API lock. Broker data stays shared."""
    return 0.0


# ---------------------------------------------------------------------------
# Stage 2 Candidate Selection (Max 10 Bullish + Max 10 Bearish + C3 Replenishment)
# ---------------------------------------------------------------------------

def ensure_stage2_selection(trade_date: date) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """Ensure initial top-10 Bullish & top-10 Bearish candidates are selected once per trade_date.

    Never pads to 10. Never selects more than 10/side. Ranking and Stage 1 thresholds unchanged.

    Initial selection is one-shot. Confirmation-3 failures are replenished later via
    ``replenish_stage2_slots`` from the Stage 1 ranked reserve pool.
    Never modifies selection once a session is frozen.
    """
    ensure_tables()
    session = get_stage2_session(trade_date)
    selected = list_stocks_for_date(trade_date, filtered_only=True, stage2_selected_only=True)

    if session and session.get("frozen"):
        return selected, session
    if selected:
        if session is None:
            bull_n = sum(1 for r in selected if r.get("bias") == BIAS_BULLISH and r.get("stage2_active", True))
            bear_n = sum(1 for r in selected if r.get("bias") == BIAS_BEARISH and r.get("stage2_active", True))
            session = upsert_stage2_session(
                trade_date,
                selected_bullish_count=bull_n,
                selected_bearish_count=bear_n,
                max_per_side=MAX_STAGE2_CANDIDATES_PER_SIDE,
            )
        return selected, session

    # First-time selection from existing Stage 1 shortlisted records.
    all_filtered = list_stocks_for_date(trade_date, filtered_only=True)
    if not all_filtered:
        sess = upsert_stage2_session(
            trade_date,
            selected_bullish_count=0,
            selected_bearish_count=0,
            max_per_side=MAX_STAGE2_CANDIDATES_PER_SIDE,
        )
        return [], sess

    bulls_all, bears_all = rank_stage1_candidates(all_filtered)
    assign_stage1_ranks(trade_date, bulls_all + bears_all)

    bulls, bears = select_stage2_candidates_from_rows(
        all_filtered, max_per_side=MAX_STAGE2_CANDIDATES_PER_SIDE
    )
    chosen = bulls + bears
    fut_map = resolve_futures_contracts(r["symbol"] for r in chosen)
    for r in chosen:
        fm = fut_map.get(r["symbol"]) or {}
        r["fut_instrument_key"] = fm.get("fut_instrument_key") or r.get("fut_instrument_key")
        r["fut_symbol"] = fm.get("fut_symbol") or r.get("fut_symbol")
        r["lot_size"] = fm.get("lot_size") or r.get("lot_size")

    mark_stage2_selection(trade_date, chosen)
    session = upsert_stage2_session(
        trade_date,
        selected_bullish_count=len(bulls),
        selected_bearish_count=len(bears),
        max_per_side=MAX_STAGE2_CANDIDATES_PER_SIDE,
    )
    return list_stocks_for_date(trade_date, filtered_only=True, stage2_selected_only=True), session


def _active_slot_rows(selected: List[Dict[str, Any]], bias: str) -> List[Dict[str, Any]]:
    """Candidates currently occupying a display slot for ``bias`` (max 10)."""
    out = []
    for r in selected:
        if r.get("bias") != bias:
            continue
        if occupies_stage2_display_slot(r):
            out.append(r)
    return out


def replenish_stage2_slots(
    trade_date: date,
    *,
    now_ist: Optional[datetime] = None,
    allow_rest_fallback: bool = True,
) -> Dict[str, Any]:
    """Promote next Stage 1-ranked reserves into empty top-10 slots after Confirmation 3 drops.

    Deterministic, no duplicates, never exceeds 10 active per side, never after freeze.
    Promoted candidates are evaluated immediately against their own completed 09:15 candle.
    """
    ensure_tables()
    now = now_ist or _now_ist()
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    session = get_stage2_session(trade_date)
    if session and session.get("frozen"):
        return {"promoted": 0, "frozen": True}

    all_filtered = list_stocks_for_date(trade_date, filtered_only=True)
    bulls_all, bears_all = rank_stage1_candidates(all_filtered)
    # Ensure absolute ranks exist for the reserve pool.
    missing_ranks = [r for r in (bulls_all + bears_all) if r.get("stage1_rank") is None]
    if missing_ranks or any(r.get("stage1_rank") is None for r in all_filtered):
        assign_stage1_ranks(trade_date, bulls_all + bears_all)
        all_filtered = list_stocks_for_date(trade_date, filtered_only=True)
        bulls_all, bears_all = rank_stage1_candidates(all_filtered)

    promoted_total = 0
    for bias, ranked in ((BIAS_BULLISH, bulls_all), (BIAS_BEARISH, bears_all)):
        # Loop until 10 active slots or reserve exhausted. Each promote is evaluated immediately
        # so a C3-failing promote frees the slot again in the same cycle.
        safety = 0
        while safety < 64:
            safety += 1
            selected = list_stocks_for_date(trade_date, filtered_only=True, stage2_selected_only=True)
            active = _active_slot_rows(selected, bias)
            if len(active) >= MAX_STAGE2_CANDIDATES_PER_SIDE:
                break
            already = [str(r.get("symbol") or "").upper() for r in selected]
            # Also exclude opposite-bias symbols that somehow share names (defensive).
            already.extend(
                str(r.get("symbol") or "").upper()
                for r in all_filtered
                if r.get("bias") != bias and r.get("stage2_selected")
            )
            nxt = next_reserve_candidates(
                ranked,
                already_selected_symbols=already,
                limit=1,
            )
            if not nxt:
                break
            cand = nxt[0]
            slot = len(active) + 1
            fut_map = resolve_futures_contracts([cand["symbol"]])
            fm = fut_map.get(cand["symbol"]) or {}
            promote_stage2_candidate(
                trade_date,
                symbol=cand["symbol"],
                stage1_rank=int(cand["stage1_rank"]),
                displayed_rank=slot,
                fut_instrument_key=fm.get("fut_instrument_key"),
                fut_symbol=fm.get("fut_symbol"),
                lot_size=fm.get("lot_size"),
                promoted_at=now,
            )
            promoted_total += 1
            # Immediate evaluation of the promoted candidate (own 09:15 candle).
            promoted_row = next(
                (
                    r
                    for r in list_stocks_for_date(trade_date, filtered_only=True, stage2_selected_only=True)
                    if r.get("symbol") == cand["symbol"]
                ),
                None,
            )
            if promoted_row:
                _evaluate_and_persist_selected(
                    trade_date,
                    [promoted_row],
                    now_ist=now,
                    allow_rest_fallback=allow_rest_fallback,
                )

    if promoted_total:
        try:
            arm_kairos_ws(trade_date=trade_date)
        except Exception:
            logger.debug("kairos WS re-arm after promotion skipped", exc_info=True)
        selected = list_stocks_for_date(trade_date, filtered_only=True, stage2_selected_only=True)
        rank_updates: List[Dict[str, Any]] = []
        for bias in (BIAS_BULLISH, BIAS_BEARISH):
            occupying = sorted(
                _active_slot_rows(selected, bias),
                key=lambda r: (int(r.get("stage1_rank") or 999), str(r.get("symbol") or "")),
            )
            for i, r in enumerate(occupying[:MAX_STAGE2_CANDIDATES_PER_SIDE], start=1):
                if r.get("displayed_rank") != i:
                    rank_updates.append({"symbol": r["symbol"], "displayed_rank": i})
        if rank_updates:
            update_stock_live_states(trade_date, rank_updates)
        bull_n = len(_active_slot_rows(selected, BIAS_BULLISH))
        bear_n = len(_active_slot_rows(selected, BIAS_BEARISH))
        upsert_stage2_session(
            trade_date,
            selected_bullish_count=bull_n,
            selected_bearish_count=bear_n,
            max_per_side=MAX_STAGE2_CANDIDATES_PER_SIDE,
        )
    return {"promoted": promoted_total, "frozen": False}


# ---------------------------------------------------------------------------
# Priority Upstox WebSocket Arming (NSE_FO Futures + Post-Freeze Active Trades)
# ---------------------------------------------------------------------------

def arm_kairos_ws(
    *,
    trade_date: Optional[date] = None,
    force_lock_sec: Optional[float] = None,
) -> Dict[str, Any]:
    """Subscribe Stage 2 NSE_FO FUT keys (and any active-trade FUT keys post-freeze) at top priority.

    WebSocket reconnection NEVER reactivates or unfreezes a frozen Stage 2 session.
    Failures are recorded in the WS arm state (then re-raised for existing callers).
    """
    td = trade_date or _today_ist()
    try:
        return _arm_kairos_ws_impl(td, force_lock_sec=force_lock_sec)
    except Exception as exc:
        _last_ws_arm.update(
            {
                "ok": False,
                "status": "FAILED",
                "error": redact(exc),
                "trade_date": td.isoformat(),
                "at": _now_ist().isoformat(),
            }
        )
        raise


def _arm_kairos_ws_impl(td: date, *, force_lock_sec: Optional[float] = None) -> Dict[str, Any]:
    ensure_tables()
    now = _now_ist()
    selected, session = ensure_stage2_selection(td)
    is_frozen = bool(session and session.get("frozen"))

    keys: List[str] = []
    if is_frozen:
        # Post-09:45 freeze: keep ONLY active trade FUT keys subscribed for intrabar exit monitoring.
        active_trades = list_kairos_trades(td, active_only=True)
        for tr in active_trades:
            ik = _normalize_ik(tr.get("fut_instrument_key"))
            if ik and ik not in keys:
                keys.append(ik)
    else:
        # Resolve any missing FUT keys on selected candidates.
        missing_syms = [r["symbol"] for r in selected if not r.get("fut_instrument_key")]
        fut_map = resolve_futures_contracts(missing_syms) if missing_syms else {}
        if fut_map:
            update_stock_live_states(
                td,
                [
                    {
                        "symbol": sym,
                        "fut_instrument_key": fm["fut_instrument_key"],
                        "fut_symbol": fm["fut_symbol"],
                        "lot_size": fm.get("lot_size"),
                    }
                    for sym, fm in fut_map.items()
                ],
            )
        for r in selected:
            st = str(r.get("stage2_state") or "").upper()
            if st in S2_TERMINAL_REJECT_STATES:
                continue
            if r.get("stage2_active") is False and st not in S2_CONFIRMED_STATES:
                continue
            fm = fut_map.get(r["symbol"]) or {}
            ik = _normalize_ik(r.get("fut_instrument_key") or fm.get("fut_instrument_key"))
            if ik and ik not in keys:
                keys.append(ik)
        # Target <=20 selected FUT keys (10/side). Never pad; never subscribe unselected Stage 1 names.
        from backend.services.kairos.config import KAIROS_WS_KEY_TARGET

        if len(keys) > int(KAIROS_WS_KEY_TARGET):
            logger.warning(
                "kairos WS arm truncated selected FUT keys %s → %s (target <=%s)",
                len(keys),
                KAIROS_WS_KEY_TARGET,
                KAIROS_WS_KEY_TARGET,
            )
            keys = keys[: int(KAIROS_WS_KEY_TARGET)]
        # Always include active trade FUT keys too (independent exit monitoring).
        for tr in list_kairos_trades(td, active_only=True):
            ik = _normalize_ik(tr.get("fut_instrument_key"))
            if ik and ik not in keys:
                keys.append(ik)

    lock_sec = 0.0

    from backend.services.upstox_market_feed import set_priority_feed_provider_keys

    res = set_priority_feed_provider_keys(
        PRIORITY_PROVIDER_NAME,
        keys,
        lock_sec=lock_sec,
    )
    ok = bool(res.get("ok"))
    info = {
        "ok": ok,
        "status": "OK" if ok else "FAILED",
        "error": None if ok else redact(res.get("reason") or "WS arm rejected"),
        "trade_date": td.isoformat(),
        "keys": len(keys),
        "frozen": is_frozen,
        "total_subscribed": res.get("total_subscribed"),
        "priority_lock": bool(res.get("priority_lock")),
        "lock_sec": round(lock_sec, 1),
        "at": now.isoformat(),
    }
    _last_ws_arm.update(info)
    return info


def mark_ws_arm_pending(trade_date: date, *, source: str, request_id: Optional[str] = None) -> None:
    """Record that a WS arm has been queued (shown as PENDING until it runs)."""
    if _ws_arm_lock.locked():
        return
    _last_ws_arm.update(
        {
            "status": "PENDING",
            "error": None,
            "trade_date": trade_date.isoformat(),
            "source": source,
            "request_id": request_id,
        }
    )


def arm_kairos_ws_tracked(
    *,
    trade_date: Optional[date] = None,
    source: str = "manual",
    request_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Arm Kairos WS independently of CSV upload; never raises, never runs two arms at once.

    Uses the persisted Stage 2 FUT keys via ``arm_kairos_ws`` (instrument selection unchanged).
    Re-arming is idempotent: provider keys are replaced as a de-duplicated set.
    """
    td = trade_date or _today_ist()
    if not _ws_arm_lock.acquire(blocking=False):
        ops_event("ws_arm_skipped", td=td.isoformat(), source=source, rid=request_id, reason="in_progress")
        return {
            "ok": False,
            "status": "IN_PROGRESS",
            "skipped": True,
            "trade_date": td.isoformat(),
            "state": get_ws_arm_state(td),
        }
    t0 = time_mod.perf_counter()
    try:
        _last_ws_arm.update(
            {
                "status": "IN_PROGRESS",
                "error": None,
                "trade_date": td.isoformat(),
                "source": source,
                "request_id": request_id,
                "started_at": _now_ist().isoformat(),
                "attempts": int(_last_ws_arm.get("attempts") or 0) + 1,
            }
        )
        try:
            info = dict(arm_kairos_ws(trade_date=td))
        except Exception as exc:
            logger.exception("kairos tracked WS arm failed td=%s source=%s", td, source)
            info = {
                "ok": False,
                "status": "FAILED",
                "error": redact(exc),
                "trade_date": td.isoformat(),
                "keys": 0,
            }
        dur = int((time_mod.perf_counter() - t0) * 1000)
        info.setdefault("status", "OK" if info.get("ok") else "FAILED")
        _last_ws_arm.update(
            {
                "ok": bool(info.get("ok")),
                "status": info["status"],
                "error": info.get("error"),
                "trade_date": td.isoformat(),
                "duration_ms": dur,
                "source": source,
                "request_id": request_id,
            }
        )
        if not _last_ws_arm.get("at") or not info.get("ok"):
            _last_ws_arm["at"] = info.get("at") or _now_ist().isoformat()
        info["duration_ms"] = dur
        info["source"] = source
        ops_event(
            "ws_arm",
            level=logging.INFO if info.get("ok") else logging.WARNING,
            td=td.isoformat(),
            source=source,
            rid=request_id,
            status=info.get("status"),
            keys=info.get("keys"),
            total=info.get("total_subscribed"),
            ms=dur,
            error=info.get("error"),
        )
        return info
    finally:
        _ws_arm_lock.release()


def get_ws_arm_state(
    trade_date: Optional[date] = None,
    *,
    ws_diag: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Operator-facing WS arm / connection state for ``trade_date`` (no secrets)."""
    td = trade_date or _today_ist()
    diag = ws_diag
    if diag is None:
        try:
            from backend.services.upstox_market_feed import feed_status

            diag = feed_status()
        except Exception:
            diag = {}
    last = dict(_last_ws_arm)
    same_day = last.get("trade_date") == td.isoformat()
    status = (last.get("status") or "NOT_ARMED") if same_day else "NOT_ARMED"
    thread_alive = bool(diag.get("thread_alive"))
    kairos_keys = int((diag.get("provider_keys") or {}).get(PRIORITY_PROVIDER_NAME, 0) or 0)
    return {
        "trade_date": td.isoformat(),
        "status": status,
        "connection": "CONNECTED" if thread_alive else "DISCONNECTED",
        "thread_alive": thread_alive,
        "feed_enabled": diag.get("enabled"),
        "kairos_keys": kairos_keys,
        "total_subscribed": diag.get("universe_keys"),
        "last_arm_at": last.get("at") if same_day else None,
        "last_arm_keys": last.get("keys") if same_day else None,
        "last_arm_source": last.get("source") if same_day else None,
        "last_arm_duration_ms": last.get("duration_ms") if same_day else None,
        "attempts": last.get("attempts") or 0,
        "error": last.get("error") if same_day else None,
        "feed_last_error": redact(diag.get("last_error")),
        "arm_in_progress": _ws_arm_lock.locked(),
    }


def disarm_kairos_ws() -> None:
    """Release Kairos priority WS lock and clear provider keys after market close."""
    try:
        from backend.services.upstox_market_feed import (
            release_priority_ws_lock,
            set_priority_feed_provider_keys,
        )

        release_priority_ws_lock(PRIORITY_PROVIDER_NAME)
        set_priority_feed_provider_keys(PRIORITY_PROVIDER_NAME, [], lock_sec=0.0)
    except Exception:
        logger.debug("kairos disarm_kairos_ws failed", exc_info=True)


# ---------------------------------------------------------------------------
# Candle Loading & Merging (WS I1 / Memory / DB + V3 REST Fallback)
# ---------------------------------------------------------------------------

def _fetch_ws_1m_from_db(instrument_keys: List[str], session_date: date) -> Dict[str, List[Dict[str, Any]]]:
    """Bulk-load today's WS 1m candles from upstox_ws_intraday_1m for all Kairos FUT keys."""
    if not instrument_keys:
        return {}
    start = IST.localize(datetime(session_date.year, session_date.month, session_date.day, 9, 15, 0))
    end = IST.localize(datetime(session_date.year, session_date.month, session_date.day, 15, 35, 0))
    grouped: Dict[str, List[Dict[str, Any]]] = {ik: [] for ik in instrument_keys}
    db = SessionLocal()
    try:
        rows = db.execute(
            text(
                """
                SELECT instrument_key, candle_time AS timestamp, open, high, low, close, volume, candle_source
                FROM upstox_ws_intraday_1m
                WHERE instrument_key = ANY(:iks)
                  AND candle_time >= :start
                  AND candle_time < :end
                ORDER BY instrument_key ASC, candle_time ASC
                """
            ),
            {"iks": instrument_keys, "start": start, "end": end},
        ).mappings().all()
        for r in rows:
            ik = _normalize_ik(r.get("instrument_key"))
            if ik and ik in grouped:
                grouped[ik].append(dict(r))
    except Exception:
        logger.debug("kairos upstox_ws_intraday_1m load failed", exc_info=True)
    finally:
        db.close()
    return grouped


def _tag_rest_bars(bars: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Mark Upstox REST historical candles as official complete ``rest_v3`` bars."""
    out: List[Dict[str, Any]] = []
    for b in bars or []:
        if not isinstance(b, dict):
            continue
        row = dict(b)
        row["candle_source"] = "rest_v3"
        row["source"] = "rest_v3"
        row["candle_complete"] = True
        out.append(row)
    return out


def _bar_ts_ist(bar: Dict[str, Any]) -> Optional[datetime]:
    ts = bar.get("timestamp") or bar.get("candle_time") or bar.get("minute_start")
    if isinstance(ts, str):
        try:
            dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
            return IST.localize(dt) if dt.tzinfo is None else dt.astimezone(IST)
        except ValueError:
            return None
    if isinstance(ts, datetime):
        return IST.localize(ts) if ts.tzinfo is None else ts.astimezone(IST)
    return None


def _merge_1m_candles(
    mem_bars: List[Dict[str, Any]],
    db_bars: List[Dict[str, Any]],
    rest_bars: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Merge 1m bars. Official I1 / REST OHLC always beat tick-sampled ``ltp_vtt``.

    Tick bars may contribute volume only when no official volume exists; they never
    overwrite official open/high/low/close used by C3/C4.
    """
    from backend.services.kairos.engine import candle_source_of, is_official_complete_candle

    merged: Dict[datetime, Dict[str, Any]] = {}

    def _ingest(bars: List[Dict[str, Any]], priority: int) -> None:
        for bar in bars or []:
            ts = _bar_ts_ist(bar)
            if ts is None:
                continue
            ms = ts.replace(second=0, microsecond=0)
            src = candle_source_of(bar)
            if priority == 3 and not src:
                src = "rest_v3"
            tagged = {**bar, "candle_source": src}
            # Fail-closed: only approved tagged sources are official (never untagged / unknown).
            official = is_official_complete_candle(tagged)
            existing = merged.get(ms)
            if existing is None:
                merged[ms] = {
                    "timestamp": ms,
                    "open": bar.get("open"),
                    "high": bar.get("high"),
                    "low": bar.get("low"),
                    "close": bar.get("close"),
                    "volume": bar.get("volume"),
                    "candle_source": src or "unknown",
                    "candle_complete": official,
                    "instrument_key": bar.get("instrument_key") or bar.get("fut_instrument_key"),
                    "_official": official,
                }
                continue
            # Volume: prefer official.
            if official and bar.get("volume") is not None:
                existing["volume"] = bar.get("volume")
            elif not existing.get("_official") and bar.get("volume") is not None:
                existing["volume"] = bar.get("volume")
            # OHLC: never let tick overwrite official; always let REST/I1 overwrite tick.
            if official:
                existing["open"] = bar.get("open") if bar.get("open") is not None else existing["open"]
                existing["high"] = bar.get("high") if bar.get("high") is not None else existing["high"]
                existing["low"] = bar.get("low") if bar.get("low") is not None else existing["low"]
                existing["close"] = bar.get("close") if bar.get("close") is not None else existing["close"]
                existing["candle_source"] = src or existing.get("candle_source")
                existing["candle_complete"] = True
                existing["_official"] = True
            elif not existing.get("_official") and priority >= 2:
                existing["open"] = bar.get("open") or existing["open"]
                existing["high"] = bar.get("high") or existing["high"]
                existing["low"] = bar.get("low") or existing["low"]
                existing["close"] = bar.get("close") or existing["close"]
                existing["candle_source"] = src or existing.get("candle_source")

    _ingest(db_bars, priority=1)
    _ingest(mem_bars, priority=2)
    _ingest(_tag_rest_bars(rest_bars), priority=3)
    return [
        {k: v for k, v in merged[m].items() if not k.startswith("_")}
        for m in sorted(merged.keys())
    ]


def _has_official_0915(ws_bars: List[Dict[str, Any]], session_date: date) -> bool:
    from backend.services.kairos.engine import is_official_complete_candle

    for b in ws_bars or []:
        ts = _bar_ts_ist(b)
        if ts is None or ts.date() != session_date:
            continue
        if ts.hour == 9 and ts.minute == 15 and is_official_complete_candle(b):
            return True
    return False


def _has_official_first_5m(bars: List[Dict[str, Any]], session_date: date) -> bool:
    return _has_official_0915(bars, session_date)


def _fetch_rest_5m_bars(ux: Any, instrument_key: str, trade_date: date, now_ist: datetime) -> List[Dict[str, Any]]:
    """Official 5-minute futures candles for C3/C4. Prefer live V3 intraday, then historical."""
    fetched: List[Dict[str, Any]] = []
    if trade_date == now_ist.date():
        try:
            raw = ux._fetch_intraday_candles_v3(instrument_key, "minutes/5")
            if raw:
                fetched = list(raw)
        except Exception:
            logger.debug("kairos REST 5m intraday failed %s", instrument_key, exc_info=True)
    if not fetched:
        try:
            raw = ux.get_historical_candles_by_instrument_key(
                instrument_key, interval="minutes/5", days_back=1, range_end_date=trade_date
            )
            if raw:
                fetched = list(raw)
        except Exception:
            logger.debug("kairos REST 5m historical failed %s", instrument_key, exc_info=True)
    return _tag_rest_bars(fetched)


def _needs_rest_1m_fallback(
    ws_bars: List[Dict[str, Any]],
    *,
    session_date: date,
    now_ist: datetime,
) -> bool:
    """True when official 09:15 is missing or WS bars are stale — never trust tick OR alone."""
    if (now_ist.hour, now_ist.minute) < (9, 16) and session_date == now_ist.date():
        return False
    if not _has_official_0915(ws_bars, session_date):
        return True
    if session_date == now_ist.date() and (now_ist.hour, now_ist.minute) <= (15, 31) and ws_bars:
        last_ts = None
        for b in ws_bars:
            ts = _bar_ts_ist(b)
            if ts is not None and (last_ts is None or ts > last_ts):
                last_ts = ts
        if last_ts is not None and (now_ist - last_ts) > timedelta(minutes=2, seconds=30):
            return True
    # Always pull REST through the C4 window so 09:16/09:17 are complete.
    if session_date == now_ist.date() and (now_ist.hour, now_ist.minute) < (9, 20):
        return True
    return False


# ---------------------------------------------------------------------------
# Active Trade Cache & Intrabar Stop Monitor (Continues AFTER 09:45 Freeze!)
# ---------------------------------------------------------------------------

def sync_active_trades_cache(trade_date: Optional[date] = None) -> int:
    """Reload ACTIVE PAPER/ACTUAL trades from PostgreSQL into fast in-memory tick cache."""
    global _ACTIVE_TRADES_LOADED_DATE
    global _ACTIVE_TRADES_RETRY_AFTER_MONO
    td = trade_date or _today_ist()
    try:
        trades = list_kairos_trades(td, active_only=True)
    except Exception:
        # Back off: the WS tick hook must not hit a failing DB on every tick.
        _ACTIVE_TRADES_RETRY_AFTER_MONO = time_mod.monotonic() + 30.0
        logger.warning("kairos sync_active_trades_cache failed — retry in 30s", exc_info=True)
        return 0
    by_ik: Dict[str, List[Dict[str, Any]]] = {}
    for tr in trades:
        ik = _normalize_ik(tr.get("fut_instrument_key"))
        if not ik:
            continue
        by_ik.setdefault(ik, []).append(tr)
    with _ACTIVE_TRADES_LOCK:
        _ACTIVE_TRADES_BY_IK.clear()
        _ACTIVE_TRADES_BY_IK.update(by_ik)
        _ACTIVE_TRADES_LOADED_DATE = td
    return len(trades)


def on_kairos_ltp_tick(
    instrument_key: str,
    *,
    ltp: float,
    now: Optional[datetime] = None,
) -> int:
    """Sub-second intrabar exit monitor callback invoked from Upstox WebSocket.

    Runs BOTH before and AFTER the 09:45 AM Stage 2 scan freeze so active PAPER
    and ACTUAL trades continue monitoring their monotonic EMA5/EMA9 stops intrabar.
    Never modifies Stage 2 candidate signals; never places automated broker orders.
    """
    ik = _normalize_ik(instrument_key)
    if not ik or ltp <= 0:
        return 0

    now_ist = now or _now_ist()
    now_ist = IST.localize(now_ist) if now_ist.tzinfo is None else now_ist.astimezone(IST)
    td = now_ist.date()

    with _ACTIVE_TRADES_LOCK:
        need_reload = _ACTIVE_TRADES_LOADED_DATE != td
    if need_reload and time_mod.monotonic() >= _ACTIVE_TRADES_RETRY_AFTER_MONO:
        sync_active_trades_cache(td)

    with _ACTIVE_TRADES_LOCK:
        bucket = list(_ACTIVE_TRADES_BY_IK.get(ik) or [])
    if not bucket:
        return 0

    persisted = 0
    for idx, tr in enumerate(bucket):
        if tr.get("status") != TRADE_STATUS_ACTIVE:
            continue
        updated, changed = evaluate_trade_intrabar_tick(tr, live_ltp=float(ltp), now_ist=now_ist)
        with _ACTIVE_TRADES_LOCK:
            cur_list = _ACTIVE_TRADES_BY_IK.get(ik)
            if cur_list:
                for i, item in enumerate(cur_list):
                    if item.get("id") == updated.get("id"):
                        cur_list[i] = updated
                        break
                if updated.get("status") != TRADE_STATUS_ACTIVE:
                    _ACTIVE_TRADES_BY_IK[ik] = [
                        x for x in cur_list if x.get("status") == TRADE_STATUS_ACTIVE
                    ]
        if changed:
            try:
                update_kairos_trade_state(updated)
                persisted += 1
                logger.info(
                    "kairos active trade %s (%s %s) updated intrabar: status=%s stop=%s mode=%s ltp=%.2f",
                    updated.get("id"),
                    updated.get("trade_type"),
                    updated.get("symbol"),
                    updated.get("status"),
                    updated.get("active_stop"),
                    updated.get("trailing_mode"),
                    float(ltp),
                )
            except Exception:
                logger.exception("kairos persist intrabar trade update failed id=%s", updated.get("id"))
    return persisted


def run_active_trades_1m_update(
    trade_date: date,
    *,
    now_ist: Optional[datetime] = None,
    allow_rest_fallback: bool = True,
) -> Dict[str, Any]:
    """Update completed-1m EMA5/EMA9 & monotonic stops for all ACTIVE trades (runs even after 09:45 freeze)."""
    now = now_ist or _now_ist()
    active_trades = list_kairos_trades(trade_date, active_only=True)
    if not active_trades:
        sync_active_trades_cache(trade_date)
        return {"active_trades": 0, "updated": 0, "breached": 0}

    from backend.services.upstox_market_feed import (
        get_ws_1m_candles_in_memory,
        get_ws_live_snapshot,
    )

    iks = sorted({ik for tr in active_trades if (ik := _normalize_ik(tr.get("fut_instrument_key")))})
    db_1m_by_ik = _fetch_ws_1m_from_db(iks, trade_date)
    ux = None
    bars_by_ik: Dict[str, List[Dict[str, Any]]] = {}

    for ik in iks:
        ws_mem = get_ws_1m_candles_in_memory(ik, trade_date)
        ws_db = db_1m_by_ik.get(ik, [])
        ws_comb = _merge_1m_candles(ws_mem, ws_db, [])
        rest_bars: List[Dict[str, Any]] = []
        if allow_rest_fallback and _needs_rest_1m_fallback(ws_comb, session_date=trade_date, now_ist=now):
            try:
                if ux is None:
                    ux = _upstox_service()
                fetched = ux.get_historical_candles_by_instrument_key(
                    ik, interval="minutes/1", days_back=1, range_end_date=trade_date
                )
                if fetched:
                    rest_bars = fetched
            except Exception:
                logger.debug("kairos active trade REST 1m fallback failed %s", ik, exc_info=True)
        bars_by_ik[ik] = _normalize_closed_1m_bars(
            _merge_1m_candles(ws_mem, ws_db, rest_bars),
            session_date=trade_date,
            now_ist=now,
            cutoff_ist=None,
        )

    updated_n = 0
    breached_n = 0
    for tr in active_trades:
        ik = _normalize_ik(tr.get("fut_instrument_key"))
        completed = bars_by_ik.get(ik or "", [])
        if completed:
            closes = [b["close"] for b in completed]
            ema5 = compute_ema_series(closes, 5)[-1]
            ema9 = compute_ema_series(closes, 9)[-1]
            last_b = completed[-1]
            tr = update_trade_on_completed_bar(
                tr,
                ema_5=ema5,
                ema_9=ema9,
                prev_completed_1m_low=last_b["low"],
                prev_completed_1m_high=last_b["high"],
                completed_bar_high=last_b["high"],
                completed_bar_low=last_b["low"],
                completed_bar_open=last_b["open"],
                completed_bar_close=last_b["close"],
                now_ist=now,
            )
        # Also apply latest live LTP check if available.
        snap = get_ws_live_snapshot(ik) if ik else None
        live_ltp = (snap or {}).get("ltp")
        if live_ltp is not None and float(live_ltp) > 0:
            tr, _ = evaluate_trade_intrabar_tick(tr, live_ltp=float(live_ltp), now_ist=now)
        update_kairos_trade_state(tr)
        updated_n += 1
        if tr.get("status") == TRADE_STATUS_STOP_BREACHED:
            breached_n += 1

    sync_active_trades_cache(trade_date)
    return {"active_trades": len(active_trades), "updated": updated_n, "breached": breached_n}


def run_exit_monitor(
    *,
    trade_date: Optional[date] = None,
    now_ist: Optional[datetime] = None,
    allow_rest_fallback: bool = False,
    source: str = "exit_monitor",
) -> Dict[str, Any]:
    """Active-trade exit monitoring, independent of the freeze lock, freeze success and 09:45.

    Non-blocking: if another caller (1m cycle or the dedicated job) is mid-update, skip.
    """
    if not _exit_monitor_lock.acquire(blocking=False):
        _last_exit_monitor["skipped_busy"] = int(_last_exit_monitor.get("skipped_busy") or 0) + 1
        return {"ok": True, "skipped": True, "reason": "exit monitor busy"}
    t0 = time_mod.monotonic()
    now = now_ist or _now_ist()
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    td = trade_date or now.date()
    try:
        info = run_active_trades_1m_update(td, now_ist=now, allow_rest_fallback=allow_rest_fallback)
        _last_exit_monitor.update(
            {
                "at": _now_ist().isoformat(),
                "ok": True,
                "source": source,
                "duration_ms": int((time_mod.monotonic() - t0) * 1000),
                "active_trades": int(info.get("active_trades") or 0),
                "breached": int(info.get("breached") or 0),
                "runs": int(_last_exit_monitor.get("runs") or 0) + 1,
                "error": None,
            }
        )
        return info
    except Exception as exc:
        logger.exception("kairos exit monitor failed (source=%s)", source)
        _last_exit_monitor.update(
            {
                "at": _now_ist().isoformat(),
                "ok": False,
                "source": source,
                "duration_ms": int((time_mod.monotonic() - t0) * 1000),
                "error": str(exc)[:300],
            }
        )
        return {"ok": False, "error": str(exc)[:300]}
    finally:
        _exit_monitor_lock.release()


def exit_monitor_heartbeat() -> Dict[str, Any]:
    return dict(_last_exit_monitor)


# ---------------------------------------------------------------------------
# Daily 09:45:00 IST Freeze (Idempotent, Backend-Enforced, Persistent, Bounded)
# ---------------------------------------------------------------------------

def _freeze_cutoff(td: date) -> datetime:
    return IST.localize(datetime(td.year, td.month, td.day, STAGE2_FREEZE_HHMM[0], STAGE2_FREEZE_HHMM[1], 0))


def _persist_wall_clock(claimed: Optional[datetime] = None) -> datetime:
    """Actual completion time: wall clock now (a simulated/injected later time wins only in replays)."""
    wall = _now_ist()
    if claimed is not None:
        c = IST.localize(claimed) if claimed.tzinfo is None else claimed.astimezone(IST)
        return max(wall, c)
    return wall


def _register_freeze_run(td: date, trigger: str, started_at: datetime) -> Dict[str, Any]:
    run = {
        "trade_date": td.isoformat(),
        "trigger": trigger,
        "started_at": started_at.isoformat(),
        "started_mono": time_mod.monotonic(),
        "thread": threading.current_thread(),
        "phase": "starting",
        "cancel": threading.Event(),
    }
    with _FREEZE_RUNS_LOCK:
        _FREEZE_RUNS[td.isoformat()] = run
    return run


def _finish_freeze_run(td: date, run: Dict[str, Any], phase: str) -> None:
    run["phase"] = phase
    run["ended_mono"] = time_mod.monotonic()
    with _FREEZE_RUNS_LOCK:
        if _FREEZE_RUNS.get(td.isoformat()) is run:
            _FREEZE_RUNS.pop(td.isoformat(), None)


def freeze_run_status(td: date) -> Optional[Dict[str, Any]]:
    """In-process freeze run for ``td``: phase, age, and whether its thread is alive."""
    with _FREEZE_RUNS_LOCK:
        run = _FREEZE_RUNS.get(td.isoformat())
    if not run:
        return None
    th = run.get("thread")
    return {
        "trade_date": run["trade_date"],
        "trigger": run["trigger"],
        "started_at": run["started_at"],
        "phase": run["phase"],
        "age_sec": round(time_mod.monotonic() - run["started_mono"], 1),
        "alive": bool(th is not None and th.is_alive()),
        "cancelled": run["cancel"].is_set(),
    }


def _bounded_final_eval(
    td: date,
    selected: List[Dict[str, Any]],
    *,
    now_ist: datetime,
    allow_rest_fallback: bool,
    cancel: threading.Event,
    budget_sec: float,
) -> Dict[str, Any]:
    """Run the final on-time evaluation in a worker with a hard time budget.

    Per-symbol persistence happens under ``gate``; on timeout we set ``cancel`` and take the
    gate so no evaluation write can land after the freeze snapshot is read.
    """
    gate = threading.Lock()
    box: Dict[str, Any] = {}
    bounded = list(selected)[: int(FREEZE_MAX_SYMBOLS)]

    def _work() -> None:
        try:
            box["res"] = _evaluate_and_persist_selected(
                td,
                bounded,
                now_ist=now_ist,
                allow_rest_fallback=allow_rest_fallback,
                allow_new_confirmations=True,
                cancel_event=cancel,
                persist_gate=gate,
            )
        except Exception as exc:  # noqa: BLE001 — reported to the freeze, never raised past it
            box["error"] = str(exc)[:300]
            logger.exception("kairos freeze final evaluation failed")

    th = threading.Thread(target=_work, name=f"kairos-freeze-final-eval-{td.isoformat()}", daemon=True)
    t0 = time_mod.monotonic()
    th.start()
    th.join(max(0.0, float(budget_sec)))
    timed_out = th.is_alive()
    gate_clear = True
    if timed_out:
        cancel.set()
        gate_clear = gate.acquire(timeout=5.0)
        if gate_clear:
            gate.release()
        logger.error(
            "kairos freeze final evaluation exceeded %.1fs budget — freezing from persisted DB state "
            "(gate_clear=%s)",
            budget_sec,
            gate_clear,
        )
    res = box.get("res") if isinstance(box.get("res"), dict) else {}
    partial = bool(
        timed_out
        or box.get("error")
        or res.get("cancelled")
        or res.get("deadline_hit")
        or len(bounded) < len(selected)
    )
    return {
        "ran": True,
        "timed_out": timed_out,
        "gate_clear": gate_clear,
        "error": box.get("error"),
        "partial": partial,
        "evaluated": res.get("evaluated", 0),
        "symbols_bounded": len(bounded),
        "symbols_selected": len(selected),
        "duration_ms": int((time_mod.monotonic() - t0) * 1000),
    }


def _persist_freeze_from_db(
    td: date,
    *,
    trigger: str,
    started_at: Optional[datetime],
    claimed_now: Optional[datetime],
    final_eval_partial: Optional[bool],
    reason_override: Optional[str] = None,
) -> Tuple[Dict[str, Any], int, bool, datetime]:
    """Freeze from persisted DB state. ``frozen_at`` / ``freeze_on_time`` are computed here, at persist."""
    final_rows = list_stocks_for_date(td, filtered_only=True, stage2_selected_only=True)
    snapshot = [
        {
            "symbol": r["symbol"],
            "bias": r["bias"],
            "stage1_rank": r.get("stage1_rank"),
            "fut_instrument_key": r.get("fut_instrument_key"),
            "stage2_state": r.get("stage2_state"),
            "vol_confirm_status": r.get("vol_confirm_status"),
            "acceptance_status": r.get("acceptance_status"),
            "signal_at": r.get("signal_at"),
            "detected_at": r.get("detected_at"),
            "signal_late": r.get("signal_late"),
            "tradable": r.get("tradable"),
            "evaluated_at": r.get("evaluated_at"),
            "candle_source": r.get("candle_source"),
            "breakout_level": r.get("breakout_level"),
            "vwap": r.get("vwap"),
            "ltp": r.get("ltp"),
            "stage2_reason": r.get("stage2_reason"),
        }
        for r in final_rows
    ]
    bull_n = sum(1 for r in final_rows if r.get("bias") == BIAS_BULLISH)
    bear_n = sum(1 for r in final_rows if r.get("bias") == BIAS_BEARISH)

    persist_at = _persist_wall_clock(claimed_now)
    on_time = persist_at <= (_freeze_cutoff(td) + timedelta(seconds=FREEZE_ON_TIME_GRACE_SEC))
    freeze_reason = reason_override or (
        "DAILY SCAN COMPLETED — FROZEN AT 09:45 AM"
        if on_time
        else f"MISSED 09:45 FREEZE — frozen at {persist_at.strftime('%H:%M:%S')} IST via {trigger}; "
        "no retrospective confirmations"
    )
    if final_eval_partial and on_time and not reason_override:
        freeze_reason += " (final evaluation partial — frozen from persisted state)"
    frozen_sess = persist_stage2_freeze(
        td,
        frozen_at=persist_at,
        final_snapshot=snapshot,
        selected_bullish_count=bull_n,
        selected_bearish_count=bear_n,
        freeze_trigger=trigger,
        freeze_reason=freeze_reason,
        freeze_on_time=on_time,
        missed_freeze=not on_time,
        freeze_started_at=started_at,
        final_eval_partial=final_eval_partial,
    )
    return frozen_sess, len(final_rows), on_time, persist_at

def freeze_stage2_session(
    *,
    trade_date: Optional[date] = None,
    now_ist: Optional[datetime] = None,
    allow_rest_fallback: bool = True,
    freeze_trigger: str = "scheduled",
    final_eval_budget_sec: Optional[float] = None,
) -> Dict[str, Any]:
    """Idempotently freeze Stage 2 candidate scanning at 09:45:00 IST (bounded and recoverable).

    - Per-trade-date advisory lock, always released in ``finally``.
    - Started on time (within grace of 09:45): the final official-candle evaluation is
      time-boxed to ``FREEZE_FINAL_EVAL_BUDGET_SEC`` over at most ``FREEZE_MAX_SYMBOLS``
      symbols; the freeze then persists from DB state whether or not it finished.
    - Late / missed (watchdog / recovery): freeze immediately from DB state, no retrospective
      CONFIRMED signals.
    - ``frozen_at`` / ``freeze_on_time`` are the actual persist wall clock, never the job start.
    - WS re-arm runs after the lock is released, and only during market hours.
    """
    ensure_tables()
    started_wall = _now_ist()
    now = now_ist or started_wall
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    td = trade_date or now.date()
    lock_key = freeze_lock_key(td)

    if not try_advisory_lock(lock_key):
        return {
            "ok": True,
            "skipped": True,
            "reason": "freeze already running",
            "trade_date": td.isoformat(),
            "run": freeze_run_status(td),
            "lock": advisory_lock_status(lock_key),
            "session": get_stage2_session(td),
        }

    run = _register_freeze_run(td, freeze_trigger, started_wall)
    end_phase = "failed"
    result: Dict[str, Any] = {}
    try:
        existing_sess = get_stage2_session(td)
        if existing_sess and existing_sess.get("frozen"):
            end_phase = "already_frozen"
            return {
                "ok": True,
                "already_frozen": True,
                "trade_date": td.isoformat(),
                "frozen_at": existing_sess.get("frozen_at"),
                "session": existing_sess,
            }

        mark_stage2_freeze_status(td, "IN_PROGRESS", started_at=started_wall)
        cutoff_dt = _freeze_cutoff(td)
        start_on_time = now <= (cutoff_dt + timedelta(seconds=FREEZE_ON_TIME_GRACE_SEC))
        selected, _sess = ensure_stage2_selection(td)

        final_eval: Dict[str, Any] = {"ran": False, "partial": None}
        if selected and start_on_time:
            run["phase"] = "final_eval"
            final_eval = _bounded_final_eval(
                td,
                selected,
                now_ist=min(now, cutoff_dt),
                allow_rest_fallback=allow_rest_fallback,
                cancel=run["cancel"],
                budget_sec=(
                    FREEZE_FINAL_EVAL_BUDGET_SEC if final_eval_budget_sec is None else final_eval_budget_sec
                ),
            )
        elif selected:
            # Late recovery: lock immediately from current DB state (no re-eval / REST).
            logger.error(
                "kairos MISSED 09:45 freeze detected at %s (trigger=%s) — "
                "freezing immediately without retrospective eval/REST",
                now.isoformat(),
                freeze_trigger,
            )

        run["phase"] = "persist"
        frozen_sess, n_frozen, on_time, persist_at = _persist_freeze_from_db(
            td,
            trigger=freeze_trigger,
            started_at=started_wall,
            claimed_now=now,
            final_eval_partial=final_eval.get("partial"),
        )
        end_phase = "frozen"

        logger.info(
            "kairos freeze complete trigger=%s on_time=%s started_at=%s frozen_at=%s final_eval=%s "
            "candidates=%s",
            freeze_trigger,
            on_time,
            started_wall.isoformat(),
            frozen_sess.get("frozen_at"),
            {k: v for k, v in final_eval.items() if k != "ran"},
            n_frozen,
        )
        _last_freeze_attempt.update(
            {
                "at": persist_at.isoformat(),
                "ok": True,
                "trigger": freeze_trigger,
                "on_time": on_time,
                "error": None,
            }
        )
        result = {
            "ok": True,
            "already_frozen": False,
            "trade_date": td.isoformat(),
            "freeze_started_at": started_wall.isoformat(),
            "frozen_at": frozen_sess.get("frozen_at"),
            "freeze_on_time": frozen_sess.get("freeze_on_time", on_time),
            "missed_freeze": frozen_sess.get("missed_freeze", not on_time),
            "freeze_trigger": freeze_trigger,
            "final_eval": final_eval,
            "candidates_frozen": n_frozen,
            "session": frozen_sess,
        }
    except Exception as exc:
        mark_stage2_freeze_status(td, "FAILED", reason=f"{freeze_trigger}: {str(exc)[:280]}")
        _last_freeze_attempt.update(
            {
                "at": _now_ist().isoformat(),
                "ok": False,
                "trigger": freeze_trigger,
                "on_time": None,
                "error": str(exc),
            }
        )
        raise
    finally:
        _finish_freeze_run(td, run, end_phase)
        advisory_unlock(lock_key)

    if _is_market_session_open(_now_ist()):
        try:
            arm_kairos_ws(trade_date=td)
        except Exception:
            logger.debug("kairos WS re-arm after 09:45 freeze skipped", exc_info=True)
    return result


def _is_market_session_open(now: datetime) -> bool:
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    return dt_time(*MARKET_OPEN_HHMM) <= now.time() <= dt_time(15, 30)


def freeze_watchdog_tick(*, now_ist: Optional[datetime] = None) -> Dict[str, Any]:
    """Watchdog: distinguish a LIVE freeze from a STUCK one and recover the latter.

    - frozen → nothing.
    - in-process run alive and younger than ``FREEZE_STUCK_SEC`` → wait (live).
    - in-process run alive but older → cancel it, mark FAILED, freeze from persisted DB state.
    - no live run here → normal (late-path) freeze; if another worker holds the lock and the
      persisted ``freeze_started_at`` is older than ``FREEZE_STUCK_SEC``, freeze from DB state.
    """
    now = now_ist or _now_ist()
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    td = now.date()
    if now < _freeze_cutoff(td):
        return {"action": "not_due"}
    sess = get_stage2_session(td)
    if sess and sess.get("frozen"):
        return {"action": "none", "frozen": True}

    run = freeze_run_status(td)
    if run and run["alive"] and run["age_sec"] < FREEZE_STUCK_SEC:
        return {"action": "wait_live", "run": run}

    if run and run["alive"]:
        with _FREEZE_RUNS_LOCK:
            live = _FREEZE_RUNS.get(td.isoformat())
        if live:
            live["cancel"].set()
        reason = f"freeze STUCK {run['age_sec']:.0f}s in phase {run['phase']} (trigger={run['trigger']})"
        logger.error("kairos freeze watchdog: %s — cancelling and freezing from persisted DB state", reason)
        mark_stage2_freeze_status(td, "FAILED", reason=reason)
        return _watchdog_fallback_freeze(td, now, reason, run)

    res = freeze_stage2_session(
        trade_date=td, now_ist=now, allow_rest_fallback=False, freeze_trigger="watchdog"
    )
    if not res.get("skipped"):
        return {"action": "late_freeze", "result": res}

    started = _parse_ist((res.get("session") or sess or {}).get("freeze_started_at"))
    age = (now - started).total_seconds() if started else None
    if age is None:
        age = (now - _freeze_cutoff(td)).total_seconds()
    if age < FREEZE_STUCK_SEC:
        return {"action": "wait_other_worker", "age_sec": round(age, 1)}
    reason = f"freeze lock held by another worker for {age:.0f}s without completion"
    logger.error("kairos freeze watchdog: %s — freezing from persisted DB state", reason)
    mark_stage2_freeze_status(td, "FAILED", reason=reason)
    return _watchdog_fallback_freeze(td, now, reason, res.get("run"))


def _watchdog_fallback_freeze(
    td: date, now: datetime, reason: str, run: Optional[Dict[str, Any]]
) -> Dict[str, Any]:
    started = _parse_ist((run or {}).get("started_at"))
    frozen_sess, n, on_time, persist_at = _persist_freeze_from_db(
        td,
        trigger="watchdog_fallback",
        started_at=started,
        claimed_now=now,
        final_eval_partial=True,
        reason_override=(
            f"09:45 FREEZE RECOVERED BY WATCHDOG — {reason}; "
            "frozen from persisted state, no retrospective confirmations"
        ),
    )
    _last_freeze_attempt.update(
        {
            "at": persist_at.isoformat(),
            "ok": True,
            "trigger": "watchdog_fallback",
            "on_time": on_time,
            "error": reason,
        }
    )
    return {"action": "fallback_freeze", "reason": reason, "candidates_frozen": n, "session": frozen_sess}


def _parse_ist(raw: Any) -> Optional[datetime]:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return IST.localize(raw) if raw.tzinfo is None else raw.astimezone(IST)
    try:
        dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except ValueError:
        return None
    return IST.localize(dt) if dt.tzinfo is None else dt.astimezone(IST)


def _evaluate_and_persist_selected(
    td: date,
    selected: List[Dict[str, Any]],
    *,
    now_ist: datetime,
    allow_rest_fallback: bool,
    allow_new_confirmations: bool = True,
    evaluated_at: Optional[datetime] = None,
    cancel_event: Optional[threading.Event] = None,
    persist_gate: Optional[threading.Lock] = None,
    deadline_mono: Optional[float] = None,
) -> Dict[str, Any]:
    """Internal helper: evaluate non-frozen Stage 2 selected candidates and persist states + events.

    Each symbol is persisted as soon as it is evaluated (progress is never lost to a later
    stall) with its own wall-clock detection time. ``cancel_event`` / ``deadline_mono`` stop
    the loop between symbols; ``persist_gate`` lets a freeze guarantee no write lands after
    its snapshot.
    """
    from backend.services.upstox_market_feed import get_ws_live_snapshot

    missing_syms = [r["symbol"] for r in selected if not r.get("fut_instrument_key")]
    fut_map = resolve_futures_contracts(missing_syms) if missing_syms else {}
    eval_wall = evaluated_at or _now_ist()
    cancelled = False
    deadline_hit = False
    persisted = 0

    def _sym_eval_at() -> datetime:
        wall = _now_ist()
        return max(wall, eval_wall) if evaluated_at is not None else wall

    def _persist(sym: str, upd: Dict[str, Any], sym_events: List[Dict[str, Any]]) -> bool:
        nonlocal persisted, total_events
        gate = persist_gate
        if gate is not None:
            gate.acquire()
        try:
            if cancel_event is not None and cancel_event.is_set():
                return False
            if sym_events:
                total_events += record_stage2_events(td, sym, sym_events)
            update_stock_live_states(td, [upd])
            persisted += 1
            return True
        finally:
            if gate is not None:
                gate.release()

    iks: List[str] = []
    ik_by_sym: Dict[str, Optional[str]] = {}
    for r in selected:
        fm = fut_map.get(r["symbol"]) or {}
        ik = _normalize_ik(r.get("fut_instrument_key") or fm.get("fut_instrument_key"))
        ik_by_sym[r["symbol"]] = ik
        if ik and ik not in iks:
            iks.append(ik)

    badges = sector_badges_for_symbols(r["symbol"] for r in selected)

    ux = None
    updates: List[Dict[str, Any]] = []
    rest_fetches = 0
    total_events = 0
    missing_official_0915 = 0
    transitions: List[str] = []

    logger.info(
        "kairos cycle evaluate start date=%s symbols=%s allow_confirms=%s now=%s",
        td.isoformat(),
        [r["symbol"] for r in selected],
        allow_new_confirmations,
        now_ist.isoformat(),
    )

    for r in selected:
        sym = r["symbol"]
        if cancel_event is not None and cancel_event.is_set():
            cancelled = True
            break
        if deadline_mono is not None and time_mod.monotonic() >= deadline_mono:
            deadline_hit = True
            logger.error(
                "kairos evaluate budget exhausted before %s — remaining symbols keep persisted state",
                sym,
            )
            break
        ik = ik_by_sym.get(sym)
        fm = fut_map.get(sym) or {}

        if not ik:
            upd = {
                "symbol": sym,
                "stage2_state": S2_PREOPEN_QUALIFIED,
                "stage2_reason": "No active NSE_FO futures contract mapped",
                "stage2_active": False,
                "evaluation_status": "NO_FUT_KEY",
                "evaluated_at": _sym_eval_at(),
            }
            updates.append(upd)
            if not _persist(sym, upd, []):
                cancelled = True
                break
            continue

        rest_bars: List[Dict[str, Any]] = []
        if allow_rest_fallback:
            try:
                if ux is None:
                    ux = _upstox_service()
                rest_bars = _fetch_rest_5m_bars(ux, ik, td, now_ist)
                if rest_bars:
                    rest_fetches += 1
            except Exception:
                logger.debug("kairos REST 5m fetch failed %s (%s)", sym, ik, exc_info=True)

        all_bars = rest_bars
        if not _has_official_first_5m(all_bars, td):
            missing_official_0915 += 1
        snap = get_ws_live_snapshot(ik)

        # Stamp instrument key on bars so wrong-contract candles cannot drive C3/C4.
        keyed_bars: List[Dict[str, Any]] = []
        for b in all_bars:
            row = dict(b)
            row.setdefault("instrument_key", ik)
            row.setdefault("fut_instrument_key", ik)
            keyed_bars.append(row)

        ev = evaluate_stage2(
            r["bias"],
            keyed_bars,
            session_date=td,
            now_ist=now_ist,
            live_snapshot=snap,
            existing_state=r,
            frozen=False,
            allow_new_confirmations=allow_new_confirmations,
            evaluated_at=_sym_eval_at(),
            expected_instrument_key=ik,
            allow_untagged_fixture=False,
        )
        events = ev.pop("events", [])
        for e in events:
            transitions.append(f"{sym}:{e.get('prev_state')}->{e.get('new_state')}")

        logger.info(
            "kairos eval %s bias=%s src=%s complete=%s c3=%s c4=%s state=%s rest=%s",
            sym,
            r.get("bias"),
            ev.get("candle_source"),
            ev.get("candle_complete"),
            ev.get("confirmation_3"),
            ev.get("confirmation_4"),
            ev.get("stage2_state"),
            bool(rest_bars),
        )

        ltp_val = None
        ltp_at = None
        if snap and snap.get("ltp") is not None and float(snap["ltp"]) > 0:
            ltp_val = float(snap["ltp"])
            ltp_at = now_ist
        elif all_bars:
            ltp_val = float(all_bars[-1]["close"])
            ltp_at = now_ist

        sec = badges.get(sym) or {}
        upd = {
            "symbol": sym,
            "fut_instrument_key": ik,
            "fut_symbol": fm.get("fut_symbol") or r.get("fut_symbol"),
            "lot_size": fm.get("lot_size") or r.get("lot_size"),
            "sector_badge": sec.get("sector_badge"),
            "sector_label": sec.get("sector_label"),
            "ltp": ltp_val,
            "last_price_at": ltp_at,
            **ev,
        }
        updates.append(upd)
        if not _persist(sym, upd, events):
            cancelled = True
            break

    logger.info(
        "kairos cycle evaluate end evaluated=%s persisted=%s of=%s cancelled=%s deadline_hit=%s "
        "rest_fallbacks=%s missing_0915=%s events=%s transitions=%s",
        len(updates),
        persisted,
        len(selected),
        cancelled,
        deadline_hit,
        rest_fetches,
        missing_official_0915,
        total_events,
        transitions,
    )
    return {
        "evaluated": persisted,
        "selected": len(selected),
        "cancelled": cancelled,
        "deadline_hit": deadline_hit,
        "rest_fallbacks": rest_fetches,
        "events_recorded": total_events,
        "missing_official_0915": missing_official_0915,
        "transitions": transitions,
    }


def run_1m_cycle(
    *,
    trade_date: Optional[date] = None,
    allow_rest_fallback: bool = True,
    now_ist: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Run 1-minute Stage 2 evaluation (until 09:45 freeze) + active trade exit updates (all day).

    Enforces the 09:45:00 IST backend cutoff:
      - At/after 09:45:00 IST, Stage 2 freezes automatically and candidate scanning stops.
      - Active PAPER and ACTUAL trades ALWAYS continue receiving completed-bar EMA5/EMA9
        updates and intrabar stop monitoring even after the 09:45 freeze!

    Never places automated broker orders. Observation-only mode
    (``KAIROS_OBSERVATION_ONLY``) does not change C1–C4 results; it only gates
    any future automatic order path via ``kairos_auto_broker_orders_enabled()``.
    """
    if kairos_auto_broker_orders_enabled():
        # No automatic order placement is implemented in this cycle. Keep the
        # guard so a future path cannot silently bypass observation mode.
        logger.warning(
            "kairos: KAIROS_AUTO_BROKER_ORDERS enabled but run_1m_cycle has no auto-order path"
        )

    ensure_tables()
    if not _cycle_lock.acquire(blocking=False):
        return {"ok": True, "skipped": True, "reason": "cycle already running"}
    got_pg = try_advisory_lock(PG_LOCK_KAIROS_1M_CYCLE)
    if not got_pg:
        _cycle_lock.release()
        return {"ok": True, "skipped": True, "reason": "cycle lock held by another worker"}

    now = now_ist or _now_ist()
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    td = trade_date or now.date()
    started = _now_ist()

    try:
        selected, session = ensure_stage2_selection(td)
        already_frozen = bool(session and session.get("frozen"))
        bull_n = sum(1 for r in selected if r.get("bias") == BIAS_BULLISH)
        bear_n = sum(1 for r in selected if r.get("bias") == BIAS_BEARISH)
        logger.info(
            "kairos 1m cycle start date=%s frozen=%s bull=%s bear=%s at=%s",
            td.isoformat(),
            already_frozen,
            bull_n,
            bear_n,
            now.isoformat(),
        )

        if already_frozen:
            trade_info = run_exit_monitor(
                trade_date=td, now_ist=now, allow_rest_fallback=allow_rest_fallback, source="cycle"
            )
            ended = _now_ist()
            info = {
                "ok": True,
                "trade_date": td.isoformat(),
                "frozen": True,
                "frozen_at": session.get("frozen_at"),
                "evaluated": 0,
                "active_trades": trade_info,
                "at": now.isoformat(),
                "started_at": started.isoformat(),
                "ended_at": ended.isoformat(),
                "duration_ms": int((ended - started).total_seconds() * 1000),
                "status": "FROZEN_TRADE_MONITOR",
                "error": None,
            }
            _last_cycle.update(info)
            return info

        if _is_at_or_past_freeze_cutoff(td, now):
            # Exit monitoring first: it must never wait on (or be skipped by) the freeze.
            trade_info = run_exit_monitor(
                trade_date=td, now_ist=now, allow_rest_fallback=allow_rest_fallback, source="cycle"
            )
            freeze_res = freeze_stage2_session(
                trade_date=td,
                now_ist=now,
                allow_rest_fallback=allow_rest_fallback,
                freeze_trigger=freeze_trigger_hint(),
            )
            ended = _now_ist()
            info = {
                "ok": True,
                "trade_date": td.isoformat(),
                "frozen": bool((freeze_res.get("session") or {}).get("frozen")),
                "freeze_skipped": bool(freeze_res.get("skipped")),
                "just_froze": not freeze_res.get("already_frozen"),
                "freeze_on_time": freeze_res.get("freeze_on_time"),
                "frozen_at": freeze_res.get("frozen_at"),
                "evaluated": freeze_res.get("candidates_frozen", 0),
                "active_trades": trade_info,
                "at": now.isoformat(),
                "started_at": started.isoformat(),
                "ended_at": ended.isoformat(),
                "duration_ms": int((ended - started).total_seconds() * 1000),
                "status": "FREEZE",
                "error": None,
            }
            _last_cycle.update(info)
            return info

        if not selected:
            ended = _now_ist()
            info = {
                "ok": True,
                "trade_date": td.isoformat(),
                "frozen": False,
                "evaluated": 0,
                "at": now.isoformat(),
                "started_at": started.isoformat(),
                "ended_at": ended.isoformat(),
                "duration_ms": int((ended - started).total_seconds() * 1000),
                "status": "NO_SELECTION",
                "error": None,
            }
            _last_cycle.update(info)
            return info

        eval_res = _evaluate_and_persist_selected(
            td,
            selected,
            now_ist=now,
            allow_rest_fallback=allow_rest_fallback,
            allow_new_confirmations=True,
            evaluated_at=started,
            deadline_mono=time_mod.monotonic() + CYCLE_EVAL_BUDGET_SEC,
        )
        replenish_res = replenish_stage2_slots(
            td, now_ist=now, allow_rest_fallback=allow_rest_fallback
        )
        trade_info = run_exit_monitor(
            trade_date=td, now_ist=now, allow_rest_fallback=allow_rest_fallback, source="cycle"
        )
        ended = _now_ist()
        info = {
            "ok": True,
            "trade_date": td.isoformat(),
            "frozen": False,
            **eval_res,
            "promoted": replenish_res.get("promoted", 0),
            "active_trades": trade_info,
            "at": now.isoformat(),
            "started_at": started.isoformat(),
            "ended_at": ended.isoformat(),
            "duration_ms": int((ended - started).total_seconds() * 1000),
            "status": "EVALUATED",
            "error": None,
        }
        _last_cycle.update(info)
        logger.info(
            "kairos 1m cycle end ok duration_ms=%s evaluated=%s",
            info["duration_ms"],
            info.get("evaluated"),
        )
        return info
    except Exception as exc:
        logger.exception("kairos run_1m_cycle failed")
        ended = _now_ist()
        info = {
            "ok": False,
            "error": str(exc)[:300],
            "at": now.isoformat(),
            "started_at": started.isoformat(),
            "ended_at": ended.isoformat(),
            "duration_ms": int((ended - started).total_seconds() * 1000),
            "status": "ERROR",
        }
        _last_cycle.update(info)
        return info
    finally:
        advisory_unlock(PG_LOCK_KAIROS_1M_CYCLE)
        _cycle_lock.release()


_freeze_trigger_hint = threading.local()


def freeze_trigger_hint(value: Optional[str] = None) -> str:
    if value is not None:
        _freeze_trigger_hint.value = value
    return getattr(_freeze_trigger_hint, "value", "cycle_cutoff")


# ---------------------------------------------------------------------------
# Stage 1 CSV Upload Entrypoint (Stage 1 parsing untouched; Stage 2 selects top 10/side)
# ---------------------------------------------------------------------------

def csv_content_sha256(raw_bytes: bytes) -> str:
    return hashlib.sha256(raw_bytes or b"").hexdigest()


def upload_replace_window_open(trade_date: date, now_ist: datetime) -> bool:
    """A different CSV may replace the day's Stage 1 only pre-market (before 09:15 IST)."""
    today = now_ist.date()
    if trade_date > today:
        return True
    if trade_date < today:
        return False
    return (now_ist.hour, now_ist.minute) < MARKET_OPEN_HHMM


def _upload_conflict_precheck(
    td: date, sha: str, now: datetime
) -> Optional[Dict[str, Any]]:
    """Fast read-only path: return the existing upload when this exact CSV is already active,
    or raise KairosUploadConflict before any enrichment work when replacement is unsafe.
    The authoritative decision is re-made under the per-date lock in ``persist_stage1_upload``."""
    state = inspect_stage1_upload_state(td)
    active = state.get("active_upload")
    if active and active.get("csv_sha256") == sha:
        return active
    has_existing = bool(active) or int(state.get("stage1_rows") or 0) > 0
    evidence = state.get("evidence") or {}
    if stage2_has_started(evidence):
        raise KairosUploadConflict(
            "STAGE2_STARTED",
            "Stage 2 has already started for this trade date. The existing Stage 1 / "
            "Stage 2 session was kept unchanged; a different CSV cannot replace it.",
            existing_upload=active,
            evidence=evidence,
        )
    if has_existing and not upload_replace_window_open(td, now):
        raise KairosUploadConflict(
            "DIFFERENT_CSV_EXISTS",
            "A different pre-open CSV is already stored for this trade date and the "
            "pre-market replace window (before 09:15 IST) has closed. Existing data kept.",
            existing_upload=active,
            evidence=evidence,
        )
    return None


def _upload_result(
    *,
    outcome: str,
    td: date,
    sha: str,
    request_id: str,
    upload: Dict[str, Any],
    session: Optional[Dict[str, Any]],
    timings: Dict[str, int],
    replaced_upload_id: Optional[int] = None,
) -> Dict[str, Any]:
    from backend.services.kairos.version import build_version_info

    sess = session or {}
    return {
        "ok": True,
        "outcome": outcome,
        "idempotent": outcome == UPLOAD_OUTCOME_IDEMPOTENT,
        "request_id": request_id,
        "trade_date": td.isoformat(),
        "csv_sha256": sha,
        "upload": upload,
        "upload_id": upload.get("id"),
        "replaced_upload_id": replaced_upload_id,
        "stage1": {
            "total_rows": upload.get("total_rows"),
            "bullish": upload.get("bullish_count"),
            "bearish": upload.get("bearish_count"),
            "selected_bullish": sess.get("selected_bullish_count"),
            "selected_bearish": sess.get("selected_bearish_count"),
        },
        "session": {
            "trade_date": td.isoformat(),
            "persisted": True,
            "frozen": bool(sess.get("frozen")),
        },
        "status": {
            "csv": "PARSED",
            "stage1": "COMPLETE",
            "session": "PERSISTED",
            "ws": None,  # filled by the router (PENDING / OK / ...)
            "mode": build_version_info()["execution_mode"],
        },
        "timings_ms": timings,
    }


def process_csv_upload(
    *,
    raw_bytes: bytes,
    filename: str,
    trade_date: Optional[date] = None,
    uploaded_by: Optional[int] = None,
    request_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Morning Setup: parse Stage 1 CSV (rules unmodified), rank, select top-10/side, and durably
    persist Stage 1 + the day's Stage 2 session. Returns right after the commit.

    Does NOT arm WS (see ``arm_kairos_ws_tracked``), run Stage 2 cycles (the scheduler owns
    them), or build the live payload. Same CSV + trade date is idempotent; replacing a day
    whose Stage 2 has started raises ``KairosUploadConflict``.
    """
    t0 = time_mod.perf_counter()
    ensure_tables()
    now = _now_ist()
    td = trade_date or now.date()
    rid = request_id or uuid.uuid4().hex[:16]
    sha = csv_content_sha256(raw_bytes)
    ops_event(
        "upload_start",
        rid=rid,
        td=td.isoformat(),
        sha=sha[:16],
        bytes=len(raw_bytes or b""),
        filename=(filename or "")[:80],
        user=uploaded_by,
    )

    # Stage 1 CSV parsing — completely unmodified.
    parsed = parse_preopen_csv(raw_bytes)
    t_parse = time_mod.perf_counter()

    existing = _upload_conflict_precheck(td, sha, now)
    if existing:
        sess = get_stage2_session(td)
        timings = {
            "parse": int((t_parse - t0) * 1000),
            "total": int((time_mod.perf_counter() - t0) * 1000),
        }
        ops_event(
            "upload_idempotent",
            rid=rid,
            td=td.isoformat(),
            sha=sha[:16],
            upload_id=existing.get("id"),
            path="precheck",
            total_ms=timings["total"],
        )
        return _upload_result(
            outcome=UPLOAD_OUTCOME_IDEMPOTENT,
            td=td,
            sha=sha,
            request_id=rid,
            upload=existing,
            session=sess,
            timings=timings,
        )

    filtered_syms = [r["symbol"] for r in parsed if r["bias"] in (BIAS_BULLISH, BIAS_BEARISH)]
    eq_keys = resolve_equity_keys(filtered_syms)
    badges = sector_badges_for_symbols(filtered_syms)

    # Rank ALL Stage 1 qualified rows, then select top 10/side for initial display. Never pad.
    bulls_all, bears_all = rank_stage1_candidates(parsed)
    rank_map: Dict[str, int] = {
        r["symbol"]: int(r["stage1_rank"]) for r in (bulls_all + bears_all)
    }
    bulls, bears = select_stage2_candidates_from_rows(
        parsed, max_per_side=MAX_STAGE2_CANDIDATES_PER_SIDE
    )
    selected_meta: Dict[str, Dict[str, Any]] = {
        r["symbol"]: r for r in (bulls + bears)
    }
    fut_map = resolve_futures_contracts(selected_meta.keys())

    for r in parsed:
        sym = r["symbol"]
        if r["bias"] in (BIAS_BULLISH, BIAS_BEARISH):
            r["instrument_key"] = eq_keys.get(sym)
            sec = badges.get(sym) or {}
            r["sector_badge"] = sec.get("sector_badge")
            r["sector_label"] = sec.get("sector_label")
            r["stage1_rank"] = rank_map.get(sym)
        if sym in selected_meta:
            meta = selected_meta[sym]
            r["stage2_selected"] = True
            r["stage2_active"] = True
            r["displayed_rank"] = meta.get("displayed_rank")
            r["initial_displayed_rank"] = meta.get("initial_displayed_rank")
            r["promoted"] = False
            r["stage2_state"] = S2_PREOPEN_QUALIFIED
            r["confirmation_3"] = "WAITING"
            r["confirmation_4"] = "WAITING"
            r["opening_strength"] = OPEN_STRENGTH_NONE
            fm = fut_map.get(sym) or {}
            r["fut_instrument_key"] = fm.get("fut_instrument_key")
            r["fut_symbol"] = fm.get("fut_symbol")
            r["lot_size"] = fm.get("lot_size")
        else:
            r["stage2_selected"] = False
            r["stage2_active"] = False
            r["displayed_rank"] = None
            r["initial_displayed_rank"] = None
            r["promoted"] = False

    t_enrich = time_mod.perf_counter()

    res = persist_stage1_upload(
        trade_date=td,
        filename=filename,
        rows=parsed,
        csv_sha256=sha,
        request_id=rid,
        uploaded_by=uploaded_by,
        replace_window_open=upload_replace_window_open(td, _now_ist()),
        selected_bullish=len(bulls),
        selected_bearish=len(bears),
    )
    t_persist = time_mod.perf_counter()
    timings = {
        "parse": int((t_parse - t0) * 1000),
        "enrich": int((t_enrich - t_parse) * 1000),
        "persist": int((t_persist - t_enrich) * 1000),
        "total": int((t_persist - t0) * 1000),
    }
    upload_meta = res.get("upload") or {}
    session = res.get("session") or (get_stage2_session(td) if res["outcome"] == UPLOAD_OUTCOME_IDEMPOTENT else None)
    ops_event(
        "upload_persisted",
        rid=rid,
        td=td.isoformat(),
        sha=sha[:16],
        outcome=res["outcome"],
        upload_id=upload_meta.get("id"),
        replaced_upload_id=res.get("replaced_upload_id"),
        rows=upload_meta.get("total_rows"),
        bull=upload_meta.get("bullish_count"),
        bear=upload_meta.get("bearish_count"),
        sel_bull=len(bulls),
        sel_bear=len(bears),
        parse_ms=timings["parse"],
        enrich_ms=timings["enrich"],
        persist_ms=timings["persist"],
        total_ms=timings["total"],
    )
    return _upload_result(
        outcome=res["outcome"],
        td=td,
        sha=sha,
        request_id=rid,
        upload=upload_meta,
        session=session,
        timings=timings,
        replaced_upload_id=res.get("replaced_upload_id"),
    )


def find_persisted_upload(trade_date: Optional[date], raw_bytes: bytes) -> Optional[Dict[str, Any]]:
    """Reconcile after an unexpected server error: is this exact CSV already persisted?"""
    td = trade_date or _today_ist()
    try:
        return find_active_upload_by_hash(td, csv_content_sha256(raw_bytes))
    except Exception:
        logger.exception("kairos find_persisted_upload failed")
        return None


# ---------------------------------------------------------------------------
# Separate PAPER & ACTUAL Trade Management (Decision-Support Monitoring Only)
# ---------------------------------------------------------------------------

def open_tracked_trade(
    *,
    trade_date: date,
    symbol: str,
    trade_type: str,
    entry_price: Optional[float] = None,
    side: Optional[str] = None,
    quantity: Optional[int] = None,
    broker_order_id: Optional[str] = None,
    notes: Optional[str] = None,
    now_ist: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Start monitoring a PAPER or ACTUAL trade (strictly separate from Stage 2 signals).

    - Rejects creating NEW trades after the 09:45 AM Stage 2 freeze.
    - Actual trades MUST supply actual broker execution ``entry_price``.
    - Never places automated broker orders or exits.
    """
    ensure_tables()
    now = now_ist or _now_ist()
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    tt = str(trade_type or "").strip().upper()
    if tt not in (TRADE_TYPE_PAPER, TRADE_TYPE_ACTUAL):
        raise ValueError("trade_type must be PAPER or ACTUAL")

    sym = str(symbol or "").strip().upper()
    sess = get_stage2_session(trade_date)
    if (sess and sess.get("frozen")) or _is_at_or_past_freeze_cutoff(trade_date, now):
        raise ValueError("Stage 2 is frozen at 09:45 AM IST — new trades and re-entries are disabled")

    selected = list_stocks_for_date(trade_date, filtered_only=True, stage2_selected_only=True)
    stock = next((r for r in selected if r["symbol"] == sym), None)
    if not stock:
        raise ValueError(f"{sym} is not in today's Stage 2 selected candidates")

    s2_state = stock.get("stage2_state")
    if tt == TRADE_TYPE_PAPER and s2_state not in S2_CONFIRMED_STATES:
        raise ValueError(f"{sym} does not have a CONFIRMED BUY/SELL signal (current: {s2_state})")
    late_signal = bool(stock.get("signal_late")) or stock.get("tradable") is False
    if s2_state in S2_CONFIRMED_STATES and late_signal:
        if tt == TRADE_TYPE_PAPER:
            raise ValueError(
                f"{sym} confirmation was detected late "
                f"(lag {stock.get('detection_lag_ms')} ms after candle close) — not eligible for entry"
            )
        # ACTUAL = an operator's real broker position: still monitored, but flagged.
        logger.warning("kairos ACTUAL trade tracked on LATE (non-tradable) signal %s", sym)
        notes = ((notes or "") + " [LATE SIGNAL — not tradable]").strip()

    eff_side = (
        str(side).strip().upper()
        if side
        else ("BUY" if stock.get("bias") == BIAS_BULLISH else "SELL")
    )
    if eff_side not in ("BUY", "SELL"):
        raise ValueError("side must be BUY or SELL")

    # Prevent duplicate active trades of same type for same symbol.
    existing_active = [
        t
        for t in list_kairos_trades(trade_date, active_only=True)
        if t["symbol"] == sym and t["trade_type"] == tt
    ]
    if existing_active:
        raise ValueError(f"An ACTIVE {tt} trade already exists for {sym} on {trade_date.isoformat()}")

    # Resolve execution price (ACTUAL requires explicit broker execution price).
    if tt == TRADE_TYPE_ACTUAL:
        if entry_price is None or float(entry_price) <= 0:
            raise ValueError("Actual trade requires a positive broker execution entry_price")
        eff_entry = float(entry_price)
    else:
        eff_entry = float(entry_price) if (entry_price is not None and float(entry_price) > 0) else float(
            stock.get("ltp") or stock.get("ready_trigger_close") or 0.0
        )
        if eff_entry <= 0:
            raise ValueError(f"Live price unavailable for {sym} paper entry")

    # Validate VWAP alignment on entry.
    vwap_val = stock.get("vwap")
    if vwap_val is not None:
        if eff_side == "BUY" and eff_entry <= float(vwap_val):
            raise ValueError(
                f"Bullish entry ({eff_entry:.2f}) must be above VWAP ({float(vwap_val):.2f})"
            )
        if eff_side == "SELL" and eff_entry >= float(vwap_val):
            raise ValueError(
                f"Bearish entry ({eff_entry:.2f}) must be below VWAP ({float(vwap_val):.2f})"
            )

    init_stop, stop_src = compute_monotonic_stop(
        side=eff_side,
        prev_stop=None,
        ema_5=stock.get("ema_5"),
        ema_9=stock.get("ema_9"),
        prev_completed_1m_low=stock.get("prev_1m_low"),
        prev_completed_1m_high=stock.get("prev_1m_high"),
        profit_1pct_reached=False,
    )

    tr = create_kairos_trade(
        trade_date=trade_date,
        symbol=sym,
        fut_instrument_key=stock.get("fut_instrument_key"),
        side=eff_side,
        trade_type=tt,
        entry_price=eff_entry,
        quantity=int(quantity) if quantity else stock.get("lot_size"),
        broker_order_id=broker_order_id,
        active_stop=init_stop,
        stop_source=stop_src,
        last_ema_5=stock.get("ema_5"),
        last_ema_9=stock.get("ema_9"),
        last_prev_1m_low=stock.get("prev_1m_low"),
        last_prev_1m_high=stock.get("prev_1m_high"),
        notes=notes,
        entry_at=now,
    )
    sync_active_trades_cache(trade_date)
    return tr


def manual_close_tracked_trade(
    trade_id: int,
    *,
    exit_price: Optional[float] = None,
    exit_reason: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    tr = get_kairos_trade(trade_id)
    if not tr:
        return None
    closed = close_kairos_trade(
        trade_id,
        exit_price=exit_price,
        exit_reason=exit_reason or "MANUAL_CLOSE",
    )
    try:
        td = date.fromisoformat(str(tr["trade_date"])[:10])
        sync_active_trades_cache(td)
    except Exception:
        pass
    return closed


# ---------------------------------------------------------------------------
# Live Dashboard Payload
# ---------------------------------------------------------------------------

def _stage2_sort_key(x: Dict[str, Any]) -> Tuple[int, int, int, int, str]:
    """Sort Bullish/Bearish rows:
       0: CONFIRMED BUY/SELL (opening-strength first, then Stage 1 rank)
       1: WAITING_FOR_CONFIRMATION_4 / OPENING_CANDLE_QUALIFIED
       2: PREOPEN_QUALIFIED
       3: DROPPED_CONFIRMATION_4
       4: DROPPED_CONFIRMATION_3
    Opening strength is precedence among equals only — never overrides confirmations.
    """
    from backend.services.kairos.config import (
        S2_FROZEN,
        S2_OPENING_CANDLE_QUALIFIED,
        S2_WAITING_FOR_CONFIRMATION_4,
    )

    st = str(x.get("stage2_state") or S2_PREOPEN_QUALIFIED).upper()
    tier_map = {
        S2_CONFIRMED_BUY: 0,
        S2_CONFIRMED_SELL: 0,
        S2_WAITING_FOR_CONFIRMATION_4: 1,
        S2_OPENING_CANDLE_QUALIFIED: 1,
        S2_DATA_INCOMPLETE: 2,
        S2_PREOPEN_QUALIFIED: 2,
        S2_DROPPED_CONFIRMATION_4: 3,
        S2_FROZEN: 3,
        S2_DROPPED_CONFIRMATION_3: 4,
    }
    tier = tier_map.get(st, 2)
    strength = str(x.get("opening_strength") or OPEN_STRENGTH_NONE).upper()
    strength_rank = 0 if strength in (OPEN_STRENGTH_OPEN_EQ_LOW, OPEN_STRENGTH_OPEN_EQ_HIGH) else 1
    s1_rank = int(x.get("stage1_rank") or 999)
    disp = int(x.get("displayed_rank") or s1_rank)
    return (tier, strength_rank, disp, s1_rank, str(x.get("symbol") or ""))


def _lazy_live_freeze_allowed(
    td: date, now: datetime, session: Optional[Dict[str, Any]], has_selected: bool
) -> bool:
    """A /live page view may trigger the missed-09:45 recovery only for today's open session.

    Never piggy-back on a live freeze run (that is the scheduler watchdog's job), and never
    freeze a past date or an after-close session from a page view — those need an explicit decision.
    """
    if not (has_selected and session) or session.get("frozen"):
        return False
    if td != now.date() or not _is_market_session_open(now):
        return False
    if not _is_at_or_past_freeze_cutoff(td, now):
        return False
    live_run = freeze_run_status(td)
    return not (live_run and live_run.get("alive"))


def get_live_payload(*, trade_date: Optional[date] = None) -> Dict[str, Any]:
    """Build Stage 2 Live Trade payload with top-10 Bullish & top-10 Bearish candidates, freeze state, events, and active trades."""
    ensure_tables()
    now = _now_ist()
    td = trade_date or _today_ist()
    upload = get_latest_upload(td)
    all_stage1 = list_stocks_for_date(td, filtered_only=True)
    selected, session = ensure_stage2_selection(td)
    latest_td = get_latest_trade_date()

    # Watchdog: if past 09:45 and still unfrozen, recover freeze WITHOUT retrospective confirms.
    if _lazy_live_freeze_allowed(td, now, session, bool(selected)):
        try:
            freeze_res = freeze_stage2_session(
                trade_date=td,
                now_ist=now,
                allow_rest_fallback=False,
                freeze_trigger="watchdog_live",
            )
            session = freeze_res.get("session") or session
            selected = list_stocks_for_date(td, filtered_only=True, stage2_selected_only=True)
        except Exception:
            logger.exception("kairos lazy/watchdog 09:45 freeze failed")

    is_frozen = bool(session and session.get("frozen"))

    try:
        from backend.services.upstox_market_feed import feed_status, get_ws_live_snapshot

        ws_diag = feed_status()
    except Exception:
        get_ws_live_snapshot = lambda _ik: None  # noqa: E731
        ws_diag = {}

    live_badges = sector_badges_for_symbols(r["symbol"] for r in selected) if selected else {}
    events = list_stage2_events(td)
    events_by_sym: Dict[str, List[Dict[str, Any]]] = {}
    for ev in events:
        events_by_sym.setdefault(ev["symbol"], []).append(ev)

    trades = list_kairos_trades(td)
    trades_by_sym: Dict[str, Dict[str, Dict[str, Any]]] = {}
    active_trades: List[Dict[str, Any]] = []
    for tr in trades:
        # Overlay live WS LTP onto active trades for real-time P&L display.
        tr_item = dict(tr)
        if tr_item.get("status") in (TRADE_STATUS_ACTIVE, TRADE_STATUS_STOP_BREACHED):
            ik = _normalize_ik(tr_item.get("fut_instrument_key"))
            snap = get_ws_live_snapshot(ik) if ik else None
            if snap and snap.get("ltp") is not None:
                tr_item["last_ltp"] = float(snap["ltp"])
            active_trades.append(tr_item)
        sym_bucket = trades_by_sym.setdefault(tr_item["symbol"], {})
        key = "paper_trade" if tr_item.get("trade_type") == TRADE_TYPE_PAPER else "actual_trade"
        if key not in sym_bucket:
            sym_bucket[key] = tr_item

    bullish: List[Dict[str, Any]] = []
    bearish: List[Dict[str, Any]] = []

    for r in selected:
        item = dict(r)
        ik = _normalize_ik(item.get("fut_instrument_key"))
        if ik:
            snap = get_ws_live_snapshot(ik)
            if snap:
                if snap.get("ltp") is not None and float(snap["ltp"]) > 0:
                    item["ltp"] = float(snap["ltp"])
                    item["ltp_source"] = "ws_fut"
                if snap.get("atp") is not None and float(snap["atp"]) > 0 and not is_frozen:
                    item["vwap"] = round(float(snap["atp"]), 4)
                if snap.get("forming_vol_complete") and snap.get("forming_vol") is not None:
                    item["current_1m_volume"] = float(snap["forming_vol"])
                    item["current_1m_vol_complete"] = True
                    item["current_1m_vol_forming"] = True
        sym = item["symbol"]
        if sym in live_badges:
            item["sector_badge"] = live_badges[sym].get("sector_badge")
            item["sector_label"] = live_badges[sym].get("sector_label")
        item["events"] = events_by_sym.get(sym, [])
        item["paper_trade"] = (trades_by_sym.get(sym) or {}).get("paper_trade")
        item["actual_trade"] = (trades_by_sym.get(sym) or {}).get("actual_trade")
        strength = str(item.get("opening_strength") or OPEN_STRENGTH_NONE).upper()
        item["is_strongest"] = item.get("stage2_state") in S2_CONFIRMED_STATES and strength in (
            OPEN_STRENGTH_OPEN_EQ_LOW,
            OPEN_STRENGTH_OPEN_EQ_HIGH,
        )
        item["is_strong_open"] = strength in (
            OPEN_STRENGTH_OPEN_EQ_LOW,
            OPEN_STRENGTH_OPEN_EQ_HIGH,
        )
        if item.get("bias") == BIAS_BULLISH:
            bullish.append(item)
        elif item.get("bias") == BIAS_BEARISH:
            bearish.append(item)

    bullish.sort(key=_stage2_sort_key)
    bearish.sort(key=_stage2_sort_key)

    # Never display more than ten candidates per direction (C3 drops are replaced, never beyond 10).
    def _cap_display(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        occupying = [r for r in rows if occupies_stage2_display_slot(r)]
        return occupying[:MAX_STAGE2_CANDIDATES_PER_SIDE]

    bullish = _cap_display(bullish)
    bearish = _cap_display(bearish)

    stage1_bull_total = sum(1 for r in all_stage1 if r.get("bias") == BIAS_BULLISH)
    stage1_bear_total = sum(1 for r in all_stage1 if r.get("bias") == BIAS_BEARISH)
    all_selected = bullish + bearish

    provider_keys = (ws_diag.get("provider_keys") or {}).get(PRIORITY_PROVIDER_NAME, 0)
    ops = build_ops_status(trade_date=td, session=session, ws_diag=ws_diag)
    stage2_started = is_frozen or bool(events) or any(r.get("evaluated_at") for r in selected)

    return {
        "ok": True,
        "trade_date": td.isoformat(),
        "latest_trade_date": latest_td.isoformat() if latest_td else None,
        "upload": upload,
        "setup": {
            "csv_uploaded": bool(upload),
            "upload_id": (upload or {}).get("id"),
            "csv_sha256": (upload or {}).get("csv_sha256"),
            "uploaded_at": (upload or {}).get("uploaded_at"),
            "stage1_complete": bool(upload) and bool(all_stage1 or (upload or {}).get("total_rows")),
            "session_persisted": session is not None,
            "stage2_started": stage2_started,
            "mode": ops.get("execution_mode"),
        },
        "bullish": bullish,
        "bearish": bearish,
        "stage2_session": {
            "trade_date": td.isoformat(),
            "max_per_side": MAX_STAGE2_CANDIDATES_PER_SIDE,
            "selected_bullish": len(bullish),
            "selected_bearish": len(bearish),
            "stage1_total_bullish": stage1_bull_total,
            "stage1_total_bearish": stage1_bear_total,
            "frozen": is_frozen,
            "frozen_at": session.get("frozen_at") if session else None,
            "freeze_trigger": session.get("freeze_trigger") if session else None,
            "freeze_reason": session.get("freeze_reason") if session else None,
            "freeze_on_time": session.get("freeze_on_time") if session else None,
            "missed_freeze": session.get("missed_freeze") if session else None,
            "freeze_cutoff_hhmm": f"{STAGE2_FREEZE_HHMM[0]:02d}:{STAGE2_FREEZE_HHMM[1]:02d}",
            **freeze_display_status(td, session, now=now),
            "banner": (
                None
                if not is_frozen
                else (
                    "DAILY SCAN COMPLETED – FROZEN AT 09:45 AM"
                    if session and session.get("freeze_on_time") is not False
                    else "STAGE 2 FROZEN LATE — NO RETROSPECTIVE SIGNALS"
                )
            ),
        },
        "ops": ops,
        "active_trades": active_trades,
        "trades": trades,
        "counts": {
            "bullish": len(bullish),
            "bearish": len(bearish),
            "confirmed_buy": sum(1 for x in bullish if x.get("stage2_state") == S2_CONFIRMED_BUY),
            "confirmed_sell": sum(1 for x in bearish if x.get("stage2_state") == S2_CONFIRMED_SELL),
            "awaiting": sum(1 for x in all_selected if x.get("stage2_state") in S2_AWAITING_STATES),
            "dropped_c3": sum(
                1 for x in all_selected if x.get("stage2_state") == S2_DROPPED_CONFIRMATION_3
            ),
            "dropped_c4": sum(
                1 for x in all_selected if x.get("stage2_state") == S2_DROPPED_CONFIRMATION_4
            ),
            "invalidated": sum(
                1 for x in all_selected if x.get("stage2_state") in S2_TERMINAL_REJECT_STATES
            ),
            "active_trades": sum(1 for t in active_trades if t.get("status") == TRADE_STATUS_ACTIVE),
            "breached_trades": sum(
                1 for t in active_trades if t.get("status") == TRADE_STATUS_STOP_BREACHED
            ),
        },
        "ws": {
            "thread_alive": bool(ws_diag.get("thread_alive")),
            "kairos_keys": int(provider_keys or 0),
            "priority": PRIORITY_PROVIDER_NAME in (ws_diag.get("priority_providers") or []),
            "priority_lock_active": ws_diag.get("priority_lock_provider") == PRIORITY_PROVIDER_NAME,
            "last_arm": dict(_last_ws_arm),
            "state": get_ws_arm_state(td, ws_diag=ws_diag),
        },
        "last_cycle": dict(_last_cycle),
        "exit_monitor": exit_monitor_heartbeat(),
        "server_time": now.isoformat(),
        "exclusive_window": _exclusive_window_payload(
            bullish=bullish,
            bearish=bearish,
            ws_diag=ws_diag,
            ops=ops,
        ),
        "no_qualified_candidates": bool(upload) and not bullish and not bearish,
        "qualified_banner": (
            "NO QUALIFIED CANDIDATES"
            if (upload and not bullish and not bearish)
            else None
        ),
    }


def _exclusive_window_payload(
    *,
    bullish: List[Dict[str, Any]],
    bearish: List[Dict[str, Any]],
    ws_diag: Dict[str, Any],
    ops: Dict[str, Any],
) -> Dict[str, Any]:
    try:
        from backend.services.kairos.exclusive_window import snapshot as ew_snapshot

        snap = ew_snapshot()
    except Exception as exc:
        snap = {"active": False, "error": str(exc)}
    selected = [
        {"symbol": r.get("symbol"), "bias": r.get("bias"), "fut_instrument_key": r.get("fut_instrument_key")}
        for r in (bullish + bearish)
    ]
    kairos_keys = int((ws_diag.get("provider_keys") or {}).get(PRIORITY_PROVIDER_NAME, 0) or 0)
    write_path = ws_diag.get("write_path") or {}
    writer = write_path.get("writer") or {}
    feed_m = write_path.get("feed") or {}
    snap.update(
        {
            "selected_bullish": len(bullish),
            "selected_bearish": len(bearish),
            "selected": selected,
            "ws_kairos_keys": kairos_keys,
            "ws_universe_keys": ws_diag.get("universe_keys"),
            "scheduler_health": {
                "scheduler_running": ops.get("scheduler_running"),
                "scanner": ops.get("scanner"),
                "next_scheduled_cycle": ops.get("next_scheduled_cycle"),
            },
            "c3_c4": {
                "dropped_c3": sum(1 for x in (bullish + bearish) if x.get("stage2_state") == S2_DROPPED_CONFIRMATION_3),
                "dropped_c4": sum(1 for x in (bullish + bearish) if x.get("stage2_state") == S2_DROPPED_CONFIRMATION_4),
                "confirmed_buy": sum(1 for x in bullish if x.get("stage2_state") == S2_CONFIRMED_BUY),
                "confirmed_sell": sum(1 for x in bearish if x.get("stage2_state") == S2_CONFIRMED_SELL),
            },
            "feed_latency": snap.get("feed_latency")
            or {
                "last_frame_ingest_ms": feed_m.get("last_frame_ingest_ms"),
                "frame_ingest_ms_p50": feed_m.get("frame_ingest_ms_p50"),
            },
            "write_commit_rates": snap.get("write_commit_rates")
            or {
                "upserts_per_sec_60s": writer.get("upserts_per_sec_60s"),
                "commits_per_sec_60s": writer.get("commits_per_sec_60s"),
            },
        }
    )
    return snap


def freeze_display_status(
    td: date, session: Optional[Dict[str, Any]], *, now: Optional[datetime] = None
) -> Dict[str, Any]:
    """UI freeze state. FROZEN only when the persisted session row says ``frozen=true``.

    NOT_DUE → PENDING (from 09:44) → IN_PROGRESS → FROZEN | FROZEN_LATE | FAILED.
    """
    now = now or _now_ist()
    now = IST.localize(now) if now.tzinfo is None else now.astimezone(IST)
    sess = session or {}
    run = freeze_run_status(td)
    failure_reason = sess.get("freeze_failure_reason")
    pending_from = IST.localize(
        datetime(td.year, td.month, td.day, FREEZE_PENDING_FROM_HHMM[0], FREEZE_PENDING_FROM_HHMM[1], 0)
    )
    session_closed = IST.localize(datetime(td.year, td.month, td.day, 15, 30, 0))
    if sess.get("frozen") is True:
        status = "FROZEN" if sess.get("freeze_on_time") is not False else "FROZEN_LATE"
    elif run and run.get("alive"):
        status = "IN_PROGRESS"
    elif str(sess.get("freeze_status") or "").upper() == "FAILED":
        status = "FAILED"
    elif str(sess.get("freeze_status") or "").upper() == "IN_PROGRESS":
        started = _parse_ist(sess.get("freeze_started_at"))
        stuck = started is not None and (now - started).total_seconds() > FREEZE_STUCK_SEC
        status = "FAILED" if stuck else "IN_PROGRESS"
    elif now > session_closed:
        status = "FAILED"
        failure_reason = failure_reason or "MISSED — session closed without a persisted freeze"
    elif now >= pending_from:
        # Includes "due but not started": stays PENDING until persisted; the watchdog acts.
        status = "PENDING"
    else:
        status = "NOT_DUE"
    return {
        "freeze_status": status,
        "freeze_started_at": sess.get("freeze_started_at"),
        "freeze_failure_reason": failure_reason,
        "final_eval_partial": sess.get("final_eval_partial"),
        "freeze_run": run,
    }


def build_ops_status(
    *,
    trade_date: Optional[date] = None,
    session: Optional[Dict[str, Any]] = None,
    ws_diag: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Compact operational health for the KAIROS dashboard /status payload."""
    from backend.services.kairos.scheduler import get_scheduler_health

    td = trade_date or _today_ist()
    sess = session if session is not None else get_stage2_session(td)
    ws = ws_diag or {}
    sched = get_scheduler_health()
    last = dict(_last_cycle)
    thread_alive = bool(ws.get("thread_alive"))
    last_cycle_at = last.get("ended_at") or last.get("at")
    feed = "DISCONNECTED"
    if thread_alive:
        feed = "HEALTHY"
        # Stale cycle during market hours → delayed.
        try:
            if last_cycle_at and _is_at_or_past_freeze_cutoff(td, _now_ist()) is False:
                lc = datetime.fromisoformat(str(last_cycle_at).replace("Z", "+00:00"))
                if lc.tzinfo is None:
                    lc = IST.localize(lc)
                if (_now_ist() - lc.astimezone(IST)) > timedelta(minutes=3):
                    feed = "DELAYED"
        except Exception:
            pass
    elif last_cycle_at:
        feed = "DELAYED"

    scanner = "STOPPED"
    if sched.get("scheduler_running"):
        scanner = "RUNNING"
        if last.get("ok") is False:
            scanner = "ERROR"
    elif sched.get("start_error"):
        scanner = "ERROR"

    freeze_status = "PENDING"
    if sess and sess.get("frozen"):
        freeze_status = "ON_TIME" if sess.get("freeze_on_time") is not False else "LATE"
    elif _is_at_or_past_freeze_cutoff(td, _now_ist()):
        freeze_status = "MISSED"

    from backend.services.kairos.version import build_version_info

    ver = build_version_info()
    return {
        "scanner": scanner,
        "scheduler_running": bool(sched.get("scheduler_running")),
        "scheduler_start_error": sched.get("start_error"),
        "last_successful_cycle_at": last_cycle_at if last.get("ok") else None,
        "last_cycle_at": last_cycle_at,
        "last_cycle_duration_ms": last.get("duration_ms"),
        "last_cycle_status": last.get("status"),
        "last_error": last.get("error") or sched.get("start_error") or _last_freeze_attempt.get("error"),
        "next_scheduled_cycle": sched.get("next_1m_cycle"),
        "freeze_job_status": {
            "status": freeze_status,
            "next_run": sched.get("next_freeze"),
            "last_attempt": dict(_last_freeze_attempt),
            "frozen": bool(sess and sess.get("frozen")),
            "frozen_at": sess.get("frozen_at") if sess else None,
            "freeze_on_time": sess.get("freeze_on_time") if sess else None,
            "missed_freeze": sess.get("missed_freeze") if sess else None,
            "freeze_trigger": sess.get("freeze_trigger") if sess else None,
            "display": freeze_display_status(td, sess),
            "lock": advisory_lock_status(freeze_lock_key(td)),
        },
        "exit_monitor": exit_monitor_heartbeat(),
        "market_data_feed": feed,
        "ws_thread_alive": thread_alive,
        "server_time": _now_ist().isoformat(),
        "app_commit": ver["app_commit"],
        "strategy_version": ver["strategy_version"],
        "observation_only": ver["observation_only"],
        "execution_mode": ver["execution_mode"],
        "auto_broker_orders": ver["auto_broker_orders"],
        "version": ver,
        "exclusive_window": _status_exclusive_snapshot(),
    }


def _status_exclusive_snapshot() -> Dict[str, Any]:
    try:
        from backend.services.kairos.exclusive_window import snapshot as ew_snapshot

        return ew_snapshot()
    except Exception as exc:
        return {"active": False, "error": str(exc)}


def get_status() -> Dict[str, Any]:
    from backend.services.upstox_market_feed import feed_status

    td = _today_ist()
    ws = feed_status()
    sess = get_stage2_session(td)
    ops = build_ops_status(trade_date=td, session=sess, ws_diag=ws)
    return {
        "ok": True,
        "ws": ws,
        "stage2_session": sess,
        "last_arm": dict(_last_ws_arm),
        "ws_arm": get_ws_arm_state(td, ws_diag=ws),
        "last_cycle": dict(_last_cycle),
        "last_freeze_attempt": dict(_last_freeze_attempt),
        "ops": ops,
        "scheduler_running": ops["scheduler_running"],
        "last_successful_cycle_at": ops["last_successful_cycle_at"],
        "last_cycle_duration": ops["last_cycle_duration_ms"],
        "last_cycle_status": ops["last_cycle_status"],
        "last_error": ops["last_error"],
        "next_scheduled_cycle": ops["next_scheduled_cycle"],
        "freeze_job_status": ops["freeze_job_status"],
        "exclusive_window": ops.get("exclusive_window"),
        "server_time": _now_ist().isoformat(),
    }


def get_trade_log_payload(
    *,
    limit_days: int = 60,
    bias: Optional[str] = None,
) -> Dict[str, Any]:
    """Date-grouped Stage 1 qualified Bullish/Bearish symbols (excludes unqualified CSV rows)."""
    ensure_tables()
    side = str(bias or "").strip().upper() or None
    if side and side not in (BIAS_BULLISH, BIAS_BEARISH):
        side = None

    rows = list_qualified_trade_log(limit_days=limit_days, bias=side)
    by_date: Dict[str, List[Dict[str, Any]]] = {}
    for r in rows:
        item = dict(r)
        d = str(item.get("trade_date") or "")[:10]
        item["trade_date"] = d
        item["direction"] = (
            "Bullish" if item.get("bias") == BIAS_BULLISH
            else "Bearish" if item.get("bias") == BIAS_BEARISH
            else str(item.get("bias") or "")
        )
        by_date.setdefault(d, []).append(item)

    sections = [{"date": d, "rows": by_date[d]} for d in sorted(by_date.keys(), reverse=True)]
    return {
        "ok": True,
        "sections": sections,
        "total": len(rows),
        "limit_days": max(1, min(int(limit_days or 60), 365)),
        "bias": side,
        "server_time": _now_ist().isoformat(),
    }
