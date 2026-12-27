"""Refresh Active Futures snapshot: quotes every run, trend once per day.

Session-day display (IST, NSE calendar via lunchedge.calendar_util):
- Trading day before 09:00 → show previous trading day's snapshot
  (08:55–08:59 still previous day; no separate prepare window).
- Trading day at/after 09:00 → show / refresh that trading day.
- Weekends and holidays → last trading day.
"""

from __future__ import annotations

import logging
import threading
from datetime import date, datetime, time as dt_time
from typing import Any, Dict, List, Optional

import pytz

from backend.services.active_futures.compute import attach_gainers_losers, build_row
from backend.services.active_futures import persistence as dbp
from backend.services.active_futures import sectors as sector_hm
from backend.services.active_futures.quotes import fetch_futures_quotes, fetch_session_day_quotes
from backend.services.active_futures.trend import ensure_trends, include_today_candle
from backend.services.active_futures.universe import load_stock_futures_universe
from backend.services.lunchedge.calendar_util import is_trading_day, previous_trading_day
from backend.services.market_holiday import should_skip_scheduled_market_jobs_ist

logger = logging.getLogger(__name__)

IST = pytz.timezone("Asia/Kolkata")
# Page switches from previous session → today at 09:00 IST (not 08:55).
SESSION_DISPLAY_CUTOVER = dt_time(9, 0)
_job_lock = threading.Lock()
_mem_snapshot: Optional[Dict[str, Any]] = None
_ema_fill_lock = threading.Lock()
_ema_fill_running = False


def _now_ist(now: Optional[datetime] = None) -> datetime:
    if now is None:
        return datetime.now(IST)
    if now.tzinfo is None:
        return IST.localize(now)
    return now.astimezone(IST)


def in_market_hours(now: Optional[datetime] = None) -> bool:
    t = _now_ist(now)
    if should_skip_scheduled_market_jobs_ist(t):
        return False
    return dt_time(9, 15) <= t.time() <= dt_time(15, 30)


def shows_today_session(now: Optional[datetime] = None) -> bool:
    """True when the UI should show today's Active Futures session (trading day ≥ 09:00 IST)."""
    t = _now_ist(now)
    return is_trading_day(t.date()) and t.time() >= SESSION_DISPLAY_CUTOVER


def session_date_for(now: Optional[datetime] = None) -> date:
    """NSE session date the page should display for *now* (IST).

    Cutover is 09:00 IST on trading days. Until then (including 08:55–08:59),
    weekends, and holidays, return the previous trading day so the UI keeps a
    complete prior snapshot instead of empty/mid-calc today data.
    """
    t = _now_ist(now)
    d = t.date()
    if shows_today_session(t):
        return d
    return previous_trading_day(d)


def _format_session_short(session: Optional[str]) -> str:
    if not session:
        return "—"
    try:
        d = date.fromisoformat(str(session)[:10])
    except ValueError:
        return str(session)
    return f"{d.day} {d.strftime('%b')}"


def _snapshot_usable(payload: Optional[Dict[str, Any]]) -> bool:
    """True when payload has real quoted rows / movers (not an empty shell)."""
    if not payload or not isinstance(payload, dict):
        return False
    try:
        quoted = int(payload.get("quoted_count") or 0)
    except (TypeError, ValueError):
        quoted = 0
    if quoted > 0:
        return True
    rows = payload.get("rows") or []
    if isinstance(rows, list) and len(rows) > 0:
        return True
    for key in ("gainers", "losers"):
        items = payload.get(key) or []
        if isinstance(items, list) and len(items) > 0:
            return True
    return False


def _matches_session(payload: Optional[Dict[str, Any]], session_iso: str) -> bool:
    if not payload:
        return False
    return str(payload.get("session_date") or "") == session_iso


def _public_payload(payload: Dict[str, Any], *, now: Optional[datetime] = None) -> Dict[str, Any]:
    t = _now_ist(now)
    out = dict(payload)
    wanted = session_date_for(t)
    session = str(out.get("session_date") or wanted.isoformat())
    out["session_date"] = session
    out["as_of_date"] = session
    out["display_session"] = session
    out["display_session_label"] = _format_session_short(session)
    out["showing_prior_session"] = session != t.date().isoformat() or not shows_today_session(t)
    out["market_open"] = in_market_hours(t)
    out["server_time_ist"] = t.strftime("%H:%M")
    updated = str(out.get("updated_hhmm") or "")
    date_short = out["display_session_label"]
    if out["market_open"] and not out["showing_prior_session"]:
        out["last_updated_label"] = f"Last updated {updated} IST" if updated else "Last updated —"
    elif out["showing_prior_session"]:
        time_bit = f" · {updated} IST" if updated else ""
        out["last_updated_label"] = f"Showing {date_short}{time_bit}"
    else:
        time_bit = f" {updated} IST" if updated else ""
        out["last_updated_label"] = f"Last session {date_short}{time_bit}"
    _attach_sector_keys(out)
    return out


def _attach_sector_keys(out: Dict[str, Any]) -> None:
    """Rows get ``sector_key`` = heatmap card key so the page can filter by sector."""
    keys = sector_hm.load_symbol_sector_keys()
    if not keys:
        return
    for name in ("rows", "gainers", "losers"):
        rows = out.get(name)
        if isinstance(rows, list):
            out[name] = sector_hm.tag_rows_with_sector_keys(rows, keys)


def _refresh_sector_heatmap(
    payload: Dict[str, Any],
    *,
    session: date,
    now: datetime,
    prior_only: bool,
    force: bool = False,
) -> bool:
    """Best-effort sector heatmap update; never raises."""
    try:
        return sector_hm.refresh_sector_heatmap(
            payload, session=session, now=now, prior_only=prior_only, force=force
        )
    except Exception:
        logger.warning("active_futures sector heatmap skipped", exc_info=True)
        return False


def _persist_sector_fill(payload: Dict[str, Any]) -> None:
    """Save a background heatmap top-up only if *payload* is still the live snapshot."""
    if not _job_lock.acquire(timeout=60):
        return
    try:
        if _mem_snapshot is not payload:
            return
        session = date.fromisoformat(str(payload.get("session_date"))[:10])
        dbp.save_snapshot(
            payload,
            session_date=session,
            stale=bool(payload.get("stale")),
            last_error=payload.get("last_error"),
        )
    finally:
        _job_lock.release()


def _kick_sector_fill(now: Optional[datetime] = None) -> None:
    """Top up the cached snapshot's heatmap when no scheduled refresh will (weekends, pre-09:00)."""
    try:
        t = _now_ist(now)
        sector_hm.fill_sector_heatmap_async(
            lambda: _mem_snapshot,
            _persist_sector_fill,
            session=session_date_for(t),
            now=t,
            prior_only=not shows_today_session(t),
        )
    except Exception:
        logger.debug("active_futures sector fill kick skipped", exc_info=True)


def _rows_need_ema(payload: Optional[Dict[str, Any]]) -> bool:
    rows = (payload or {}).get("rows") or []
    return any(isinstance(row, dict) and "ema_bars" not in row for row in rows)


def _apply_ema_fields(payload: Dict[str, Any], trends: Dict[str, Dict[str, Any]]) -> None:
    for name in ("rows", "gainers", "losers"):
        for row in payload.get(name) or []:
            if not isinstance(row, dict):
                continue
            details = trends.get(str(row.get("symbol") or "")) or {}
            row["ema20"] = details.get("ema20")
            row["ema50"] = details.get("ema50")
            row["ema_close"] = details.get("ema_close")
            row["ema_bars"] = int(details.get("ema_bars") or 0)


def _run_ema_fill() -> None:
    """Patch EMA20/EMA50 onto a snapshot saved before those fields existed."""
    global _ema_fill_running, _mem_snapshot
    try:
        payload = _mem_snapshot or dbp.load_snapshot()
        if not payload or not _rows_need_ema(payload):
            return
        t = _now_ist()
        as_of = session_date_for(t)
        universe = load_stock_futures_universe()
        if not universe:
            return
        trends = ensure_trends(
            universe,
            as_of=as_of,
            include_today=include_today_candle(t) and shows_today_session(t),
        )
        if not _job_lock.acquire(timeout=60):
            return
        try:
            live = _mem_snapshot or payload
            if not _rows_need_ema(live):
                return
            patched = dict(live)
            for name in ("rows", "gainers", "losers"):
                patched[name] = [dict(row) if isinstance(row, dict) else row for row in (live.get(name) or [])]
            _apply_ema_fields(patched, trends)
            session = date.fromisoformat(str(patched.get("session_date") or as_of.isoformat())[:10])
            dbp.save_snapshot(
                patched,
                session_date=session,
                stale=bool(patched.get("stale")),
                last_error=patched.get("last_error"),
            )
            _mem_snapshot = patched
        finally:
            _job_lock.release()
    except Exception:
        logger.warning("active_futures ema fill skipped", exc_info=True)
    finally:
        with _ema_fill_lock:
            _ema_fill_running = False


def _kick_ema_fill() -> None:
    """Fill EMA fields on the cached snapshot when the daily trend cache predates them."""
    global _ema_fill_running
    try:
        if not _rows_need_ema(_mem_snapshot):
            return
        with _ema_fill_lock:
            if _ema_fill_running:
                return
            _ema_fill_running = True
        threading.Thread(target=_run_ema_fill, daemon=True, name="active_futures_ema").start()
    except Exception:
        logger.debug("active_futures ema fill kick skipped", exc_info=True)


def get_snapshot(*, refresh_if_empty: bool = True, now: Optional[datetime] = None) -> Dict[str, Any]:
    out = _get_snapshot(refresh_if_empty=refresh_if_empty, now=now)
    _kick_sector_fill(now)
    _kick_ema_fill()
    return out


def _get_snapshot(*, refresh_if_empty: bool = True, now: Optional[datetime] = None) -> Dict[str, Any]:
    global _mem_snapshot
    t = _now_ist(now)
    wanted = session_date_for(t)
    wanted_iso = wanted.isoformat()
    payload = _mem_snapshot or dbp.load_snapshot()
    if payload:
        stored = str(payload.get("session_date") or "")
        # After 09:00 cutover, refresh once if cache is still the prior session.
        if shows_today_session(t) and stored and stored != wanted_iso:
            if refresh_if_empty:
                try:
                    return refresh_snapshot(reason="session-cutover", now=t)
                except Exception as exc:
                    logger.exception("active_futures session-cutover refresh failed")
                    stale = dict(payload)
                    stale["stale"] = True
                    stale["last_error"] = str(exc)
                    _mem_snapshot = stale
                    return _public_payload(stale, now=t)
            return _public_payload(payload, now=t)
        # Before 09:00 / non-session: serve prior day only. Refill from daily candles
        # if cache is missing that session or is an empty shell.
        if not shows_today_session(t):
            if _matches_session(payload, wanted_iso) and _snapshot_usable(payload):
                _mem_snapshot = payload
                return _public_payload(payload, now=t)
            if refresh_if_empty:
                try:
                    return refresh_snapshot(reason="prior-session-fill", now=t)
                except Exception as exc:
                    logger.exception("active_futures prior-session-fill failed")
                    if _snapshot_usable(payload):
                        stale = dict(payload)
                        stale["stale"] = True
                        stale["last_error"] = str(exc)
                        _mem_snapshot = stale
                        return _public_payload(stale, now=t)
                    return _public_payload(
                        {
                            "ok": False,
                            "gainers": [],
                            "losers": [],
                            "gainer_count": 0,
                            "loser_count": 0,
                            "stale": True,
                            "last_error": str(exc),
                            "updated_hhmm": None,
                            "session_date": wanted_iso,
                        },
                        now=t,
                    )
            if _snapshot_usable(payload):
                _mem_snapshot = payload
                return _public_payload(payload, now=t)
        _mem_snapshot = payload
        return _public_payload(payload, now=t)
    if refresh_if_empty:
        try:
            reason = "prior-session-fill" if not shows_today_session(t) else "empty-cache"
            return refresh_snapshot(reason=reason, now=t)
        except Exception as exc:
            logger.exception("active_futures empty-cache refresh failed")
            return _public_payload(
                {
                    "ok": False,
                    "gainers": [],
                    "losers": [],
                    "gainer_count": 0,
                    "loser_count": 0,
                    "stale": True,
                    "last_error": str(exc),
                    "updated_hhmm": None,
                    "session_date": wanted_iso,
                },
                now=t,
            )
    return _public_payload(
        {
            "ok": False,
            "gainers": [],
            "losers": [],
            "gainer_count": 0,
            "loser_count": 0,
            "stale": False,
            "updated_hhmm": None,
            "session_date": wanted_iso,
        },
        now=t,
    )


def refresh_snapshot(
    *,
    reason: str = "scheduled",
    now: Optional[datetime] = None,
    force: bool = False,
) -> Dict[str, Any]:
    """Fetch quotes, apply cached daily trend, persist. On failure keep last good data.

    Before 09:00 IST (and on weekends/holidays), keep a usable prior-day snapshot
    instead of overwriting it on restart. A missing/empty prior-session cache is
    refilled from live quotes (overnight still carry prior OHLC/LTP) with daily
    candle gaps filled in. Pass force=True to rebuild even when a usable cache
    exists; sparse rebuilds that quote far fewer names than the existing cache
    are refused.
    """
    global _mem_snapshot
    if not _job_lock.acquire(blocking=False):
        existing = _mem_snapshot or dbp.load_snapshot()
        if existing:
            return _public_payload(existing, now=now)
        _job_lock.acquire()
    try:
        dbp.ensure_tables()
        t = _now_ist(now)
        as_of = session_date_for(t)
        prior_only = not shows_today_session(t)
        existing = _mem_snapshot or dbp.load_snapshot()
        # Before 09:00 (and on non-sessions), keep a usable prior-day snapshot.
        # Never overwrite it with live pre-open quotes; refill only from that
        # session's completed daily candles when the cache is missing/empty.
        if prior_only and not force:
            if _matches_session(existing, as_of.isoformat()) and _snapshot_usable(existing):
                _mem_snapshot = existing
                return _public_payload(existing, now=t)

        universe = load_stock_futures_universe()
        if not universe:
            raise RuntimeError("arbitrage_master returned no stock futures")

        keys = [u["future_key"] for u in universe if u.get("future_key")]
        # Live quotes still expose prior-session OHLC/LTP overnight; use them for
        # prior-day fills. Daily candles alone are sparse for many stock futures.
        quotes = fetch_futures_quotes(keys)
        if prior_only:
            missing = [k for k in keys if k not in quotes]
            if missing:
                try:
                    quotes.update(fetch_session_day_quotes(missing, as_of))
                except Exception:
                    logger.warning(
                        "active_futures prior-session candle fill failed for %s keys",
                        len(missing),
                        exc_info=True,
                    )
        if not quotes:
            raise RuntimeError("no usable futures quotes (missing/zero open or LTP)")

        trends = ensure_trends(
            universe,
            as_of=as_of,
            include_today=include_today_candle(t) and not prior_only,
        )

        rows: List[Dict[str, Any]] = []
        skipped = 0
        for u in universe:
            q = quotes.get(u["future_key"])
            if not q:
                skipped += 1
                continue
            built = build_row(
                symbol=u["symbol"],
                sector=u.get("sector") or "",
                ltp=q["ltp"],
                today_open=q["open"],
                trend=trends.get(u["symbol"]),
                future_symbol=u.get("future_symbol") or "",
                instrument_key=u.get("future_key") or "",
            )
            if built is None:
                skipped += 1
                continue
            rows.append(built)

        if not rows:
            raise RuntimeError("all symbols skipped (missing or zero open)")

        packed = attach_gainers_losers(rows)
        # Publish quotes/% first — never wait on 15m candle/RVOL enrich (Upstox RL).
        payload = {
            "ok": True,
            "reason": reason,
            "universe_count": len(universe),
            "quoted_count": len(rows),
            "skipped_count": skipped,
            "streak_fetches": 0,
            "rows": packed["rows"],
            "gainers": packed["gainers"],
            "losers": packed["losers"],
            "gainer_count": packed["gainer_count"],
            "loser_count": packed["loser_count"],
            "sectors": packed["sectors"],
            "session_date": as_of.isoformat(),
            "updated_hhmm": t.strftime("%H:%M"),
            "updated_at": t.isoformat(),
            "stale": False,
            "last_error": None,
        }
        prev_hm = (existing or {}).get("sector_heatmap")
        if isinstance(prev_hm, dict) and str(prev_hm.get("session_date") or "") == as_of.isoformat():
            payload["sector_heatmap"] = prev_hm
        # Never replace a richer prior-session cache with a sparse rebuild.
        if (
            prior_only
            and existing
            and _matches_session(existing, as_of.isoformat())
            and _snapshot_usable(existing)
        ):
            try:
                prev_q = int(existing.get("quoted_count") or 0)
            except (TypeError, ValueError):
                prev_q = 0
            if prev_q > 0 and len(rows) < max(20, int(prev_q * 0.5)):
                logger.warning(
                    "active_futures refusing sparse prior rebuild quoted=%s prev=%s reason=%s",
                    len(rows),
                    prev_q,
                    reason,
                )
                _mem_snapshot = existing
                return _public_payload(existing, now=t)

        dbp.save_snapshot(payload, session_date=as_of, stale=False, last_error=None)
        _mem_snapshot = payload
        logger.info(
            "active_futures refresh ok reason=%s quoted=%s gainers=%s losers=%s skipped=%s",
            reason,
            len(rows),
            payload["gainer_count"],
            payload["loser_count"],
            skipped,
        )

        # Sector heatmap AFTER publish: one index batch per 15m bucket; persisted
        # with the enrich save below (or on its own if enrich fails).
        sector_changed = _refresh_sector_heatmap(
            payload,
            session=as_of,
            now=t,
            prior_only=prior_only,
            force=reason == "after-close",
        )

        # Best-effort 15m streak + RVOL enrich AFTER publish. Hard timeout /
        # skip-on-error inside enrich; never let failure or RL block the next LTP tick.
        # Metrics cache by 15m bucket so mid-bucket quote refreshes stay cheap.
        try:
            from backend.services.active_futures.streak import (
                enrich_rows_with_candle_runs,
                interleave_gainers_losers,
            )

            movers = interleave_gainers_losers(packed["gainers"], packed["losers"])
            streak_fetches = enrich_rows_with_candle_runs(movers, session=as_of, now=t)
            payload["streak_fetches"] = streak_fetches
            # Re-pack lists so gainers/losers carry enrich fields from shared row objects
            packed2 = attach_gainers_losers(packed["rows"])
            payload["gainers"] = packed2["gainers"]
            payload["losers"] = packed2["losers"]
            payload["gainer_count"] = packed2["gainer_count"]
            payload["loser_count"] = packed2["loser_count"]
            payload["sectors"] = packed2["sectors"]
            dbp.save_snapshot(payload, session_date=as_of, stale=False, last_error=None)
            _mem_snapshot = payload
        except Exception:
            logger.warning(
                "active_futures candle-run enrich skipped after publish reason=%s",
                reason,
                exc_info=True,
            )
            if sector_changed:
                try:
                    dbp.save_snapshot(payload, session_date=as_of, stale=False, last_error=None)
                except Exception:
                    logger.warning("active_futures sector heatmap save failed", exc_info=True)

        return _public_payload(payload, now=t)
    except Exception as exc:
        logger.exception("active_futures refresh failed reason=%s", reason)
        try:
            dbp.mark_stale(str(exc))
        except Exception:
            pass
        existing = _mem_snapshot or dbp.load_snapshot()
        if existing:
            existing = dict(existing)
            existing["stale"] = True
            existing["last_error"] = str(exc)
            _mem_snapshot = existing
            return _public_payload(existing, now=now)
        raise
    finally:
        _job_lock.release()


def debug_symbols(symbols: List[str], *, now: Optional[datetime] = None) -> List[Dict[str, Any]]:
    """Open / LTP / % / pivots / trend for a handful of names (TradingView check)."""
    t = _now_ist(now)
    wanted = {s.strip().upper() for s in symbols if s and s.strip()}
    universe = [u for u in load_stock_futures_universe() if u["symbol"] in wanted]
    keys = [u["future_key"] for u in universe]
    quotes = fetch_futures_quotes(keys) if keys else {}
    as_of = session_date_for(t)
    include_today = include_today_candle(t)
    out: List[Dict[str, Any]] = []
    from backend.services.active_futures.compute import pct_change_from_open
    from backend.services.active_futures.trend import resolve_trend_for_symbol

    for u in universe:
        q = quotes.get(u["future_key"]) or {}
        trend = resolve_trend_for_symbol(u, as_of=as_of, include_today=include_today, force=True)
        pct = pct_change_from_open(q.get("ltp"), q.get("open"))
        out.append(
            {
                "symbol": u["symbol"],
                "future_symbol": u.get("future_symbol"),
                "open": q.get("open"),
                "ltp": q.get("ltp"),
                "pct_change": None if pct is None else round(pct, 4),
                "high_level": trend.get("high_level"),
                "low_level": trend.get("low_level"),
                "last_pivot_high": trend.get("last_pivot_high"),
                "prev_pivot_high": trend.get("prev_pivot_high"),
                "last_pivot_low": trend.get("last_pivot_low"),
                "prev_pivot_low": trend.get("prev_pivot_low"),
                "state": trend.get("state"),
                "trend": trend.get("trend"),
                "source": trend.get("source"),
                "candle_count": trend.get("candle_count"),
                "last_bar_date": trend.get("last_bar_date"),
            }
        )
    return out
