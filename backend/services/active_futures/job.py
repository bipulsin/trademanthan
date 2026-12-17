"""Refresh Active Futures snapshot: quotes every run, trend once per day."""

from __future__ import annotations

import logging
import threading
from datetime import datetime, time as dt_time
from typing import Any, Dict, List, Optional

import pytz

from backend.services.active_futures.compute import attach_gainers_losers, build_row
from backend.services.active_futures import persistence as dbp
from backend.services.active_futures.quotes import fetch_futures_quotes
from backend.services.active_futures.trend import ensure_trends, include_today_candle
from backend.services.active_futures.universe import load_stock_futures_universe
from backend.services.lunchedge.calendar_util import is_trading_day, previous_trading_day
from backend.services.market_holiday import should_skip_scheduled_market_jobs_ist

logger = logging.getLogger(__name__)

IST = pytz.timezone("Asia/Kolkata")
_job_lock = threading.Lock()
_mem_snapshot: Optional[Dict[str, Any]] = None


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


def session_date_for(now: Optional[datetime] = None):
    """Last NSE session whose futures open/LTP the snapshot represents."""
    t = _now_ist(now)
    d = t.date()
    if is_trading_day(d) and t.time() >= dt_time(9, 15):
        return d
    return previous_trading_day(d)


def _public_payload(payload: Dict[str, Any], *, now: Optional[datetime] = None) -> Dict[str, Any]:
    t = _now_ist(now)
    out = dict(payload)
    out["market_open"] = in_market_hours(t)
    out["server_time_ist"] = t.strftime("%H:%M")
    updated = str(out.get("updated_hhmm") or "")
    session = str(out.get("session_date") or "")
    if out["market_open"]:
        out["last_updated_label"] = f"Last updated {updated} IST" if updated else "Last updated —"
    else:
        date_bit = session or "—"
        time_bit = f" {updated} IST" if updated else ""
        out["last_updated_label"] = f"Last session {date_bit}{time_bit}"
    return out


def get_snapshot(*, refresh_if_empty: bool = True) -> Dict[str, Any]:
    global _mem_snapshot
    payload = _mem_snapshot or dbp.load_snapshot()
    if payload:
        _mem_snapshot = payload
        return _public_payload(payload)
    if refresh_if_empty:
        try:
            return refresh_snapshot(reason="empty-cache")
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
                    "session_date": None,
                }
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
            "session_date": None,
        }
    )


def refresh_snapshot(*, reason: str = "scheduled", now: Optional[datetime] = None) -> Dict[str, Any]:
    """Fetch quotes, apply cached daily trend, persist. On failure keep last good data."""
    global _mem_snapshot
    if not _job_lock.acquire(blocking=False):
        existing = _mem_snapshot or dbp.load_snapshot()
        if existing:
            return _public_payload(existing, now=now)
        _job_lock.acquire()
    try:
        dbp.ensure_tables()
        t = _now_ist(now)
        universe = load_stock_futures_universe()
        if not universe:
            raise RuntimeError("arbitrage_master returned no stock futures")

        keys = [u["future_key"] for u in universe if u.get("future_key")]
        quotes = fetch_futures_quotes(keys)
        if not quotes:
            raise RuntimeError("no usable futures quotes (missing/zero open or LTP)")

        as_of = session_date_for(t)
        trends = ensure_trends(
            universe,
            as_of=as_of,
            include_today=include_today_candle(t),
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
        # 5m continuous runs only for visible movers (±1%) to avoid rate-limit storms.
        try:
            from backend.services.active_futures.streak import enrich_rows_with_candle_runs

            movers = list(packed["gainers"]) + list(packed["losers"])
            streak_fetches = enrich_rows_with_candle_runs(movers, session=as_of, now=t)
        except Exception:
            logger.exception("active_futures candle-run enrich failed")
            streak_fetches = 0

        payload = {
            "ok": True,
            "reason": reason,
            "universe_count": len(universe),
            "quoted_count": len(rows),
            "skipped_count": skipped,
            "streak_fetches": streak_fetches,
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
