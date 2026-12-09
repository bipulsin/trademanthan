"""Core orchestration for TWCTO Kairos (CSV upload, priority WS, 1m momentum, sector badges)."""

from __future__ import annotations

import logging
import threading
from datetime import date, datetime, time as dt_time, timedelta
from typing import Any, Dict, Iterable, List, Optional, Tuple

import pytz
from sqlalchemy import text

from backend.config import settings
from backend.database import SessionLocal
from backend.services.kairos.config import (
    BIAS_BEARISH,
    BIAS_BULLISH,
    PRIORITY_LOCK_END_HHMM,
    PRIORITY_PROVIDER_NAME,
    STAGE_ARMED,
    STAGE_INVALID,
    STAGE_READY_BUY,
    STAGE_READY_SELL,
)
from backend.services.kairos.csv_processor import parse_preopen_csv
from backend.services.kairos.engine import evaluate_1m_momentum
from backend.services.kairos.persistence import (
    ensure_tables,
    get_latest_trade_date,
    get_latest_upload,
    list_stocks_for_date,
    save_upload_batch,
    update_stock_live_states,
)

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")

_cycle_lock = threading.Lock()
_last_cycle: Dict[str, Any] = {"at": None, "ok": None, "error": None, "evaluated": 0}
_last_ws_arm: Dict[str, Any] = {"at": None, "ok": None, "keys": 0, "priority_lock": False}


def _now_ist() -> datetime:
    return datetime.now(IST)


def _today_ist() -> date:
    return _now_ist().date()


def _normalize_ik(raw: Optional[str]) -> Optional[str]:
    s = str(raw or "").strip().replace(":", "|")
    return s or None


def _upstox_service():
    from backend.services.upstox_service import UpstoxService

    ux = UpstoxService(settings.UPSTOX_API_KEY, settings.UPSTOX_API_SECRET)
    try:
        ux.reload_token_from_storage()
    except Exception:
        pass
    return ux


def resolve_equity_keys(symbols: Iterable[str]) -> Dict[str, Optional[str]]:
    """Resolve NSE equity Upstox instrument keys (NSE_EQ|INE...) for symbols."""
    uniq = sorted({str(s or "").strip().upper() for s in symbols if str(s or "").strip()})
    if not uniq:
        return {}
    out: Dict[str, Optional[str]] = {}

    # 1. Fast lookup from arbitrage_master when available.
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

    # 2. Resolve any remaining symbols via UpstoxService / ISIN / instruments_downloader.
    missing = [s for s in uniq if s not in out]
    if missing:
        ux = _upstox_service()
        for sym in missing:
            try:
                ik = _normalize_ik(ux.get_instrument_key(sym))
                if ik and "|" in ik:
                    out[sym] = ik
                else:
                    out[sym] = None
            except Exception:
                out[sym] = None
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
    """Compute remaining seconds until 09:30 IST during the 09:14–09:30 priority window."""
    tt = now.time()
    if dt_time(9, 14, 0) <= tt < dt_time(*PRIORITY_LOCK_END_HHMM, 0):
        end_dt = now.replace(
            hour=PRIORITY_LOCK_END_HHMM[0],
            minute=PRIORITY_LOCK_END_HHMM[1],
            second=0,
            microsecond=0,
        )
        return max(30.0, (end_dt - now).total_seconds())
    return 0.0


def arm_kairos_ws(
    *,
    trade_date: Optional[date] = None,
    force_lock_sec: Optional[float] = None,
) -> Dict[str, Any]:
    """Arm Upstox WS with top priority (index 0 of chunk 0) for Kairos filtered symbols."""
    ensure_tables()
    td = trade_date or _today_ist()
    all_rows = list_stocks_for_date(td, filtered_only=True)
    # Exclude INVALID symbols from WS data pull.
    rows = [r for r in all_rows if r.get("signal_stage") != STAGE_INVALID]
    if not rows:
        try:
            from backend.services.upstox_market_feed import clear_feed_provider_keys

            clear_feed_provider_keys(PRIORITY_PROVIDER_NAME)
        except Exception:
            pass
        info = {
            "ok": True,
            "trade_date": td.isoformat(),
            "keys": 0,
            "priority_lock": False,
            "reason": "no active (non-invalid) bullish/bearish symbols for date",
            "at": _now_ist().isoformat(),
        }
        _last_ws_arm.update(info)
        return info

    # Ensure every filtered symbol has a resolved equity instrument key.
    missing_syms = [r["symbol"] for r in rows if not r.get("instrument_key")]
    resolved = resolve_equity_keys(missing_syms) if missing_syms else {}
    if resolved:
        updates = [
            {
                "symbol": sym,
                "instrument_key": ik,
                "sector_badge": next((r.get("sector_badge") for r in rows if r["symbol"] == sym), None),
                "sector_label": next((r.get("sector_label") for r in rows if r["symbol"] == sym), None),
            }
            for sym, ik in resolved.items()
            if ik
        ]
        if updates:
            update_stock_live_states(td, updates)

    keys: List[str] = []
    for r in rows:
        ik = _normalize_ik(r.get("instrument_key") or resolved.get(r["symbol"]))
        if ik and ik not in keys:
            keys.append(ik)

    now = _now_ist()
    lock_sec = float(force_lock_sec) if force_lock_sec is not None else _priority_lock_seconds(now)

    from backend.services.upstox_market_feed import set_priority_feed_provider_keys

    res = set_priority_feed_provider_keys(
        PRIORITY_PROVIDER_NAME,
        keys,
        lock_sec=lock_sec,
    )
    info = {
        "ok": bool(res.get("ok")),
        "trade_date": td.isoformat(),
        "keys": len(keys),
        "total_subscribed": res.get("total_subscribed"),
        "priority_lock": bool(res.get("priority_lock")),
        "lock_sec": round(lock_sec, 1),
        "at": now.isoformat(),
    }
    _last_ws_arm.update(info)
    return info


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


def _fetch_ws_1m_from_db(instrument_keys: List[str], session_date: date) -> Dict[str, List[Dict[str, Any]]]:
    """Bulk-load today's WS 1m candles from upstox_ws_intraday_1m for all Kairos keys."""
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
                SELECT instrument_key, candle_time AS timestamp, open, high, low, close, volume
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


def _merge_1m_candles(
    mem_bars: List[Dict[str, Any]],
    db_bars: List[Dict[str, Any]],
    rest_bars: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """Merge 1m bars with WS memory taking precedence over DB and REST fallback."""
    merged: Dict[datetime, Dict[str, Any]] = {}
    for source_list in (rest_bars, db_bars, mem_bars):
        for bar in source_list or []:
            ts = bar.get("timestamp")
            if isinstance(ts, str):
                try:
                    dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
                    ts = IST.localize(dt) if dt.tzinfo is None else dt.astimezone(IST)
                except ValueError:
                    continue
            elif isinstance(ts, datetime):
                ts = IST.localize(ts) if ts.tzinfo is None else ts.astimezone(IST)
            else:
                continue
            ms = ts.replace(second=0, microsecond=0)
            merged[ms] = {
                "timestamp": ms,
                "open": bar.get("open"),
                "high": bar.get("high"),
                "low": bar.get("low"),
                "close": bar.get("close"),
                "volume": bar.get("volume"),
            }
    return [merged[k] for k in sorted(merged.keys())]


def _needs_rest_1m_fallback(
    ws_bars: List[Dict[str, Any]],
    *,
    session_date: date,
    now_ist: datetime,
) -> bool:
    """True if market is past 09:16 and WS bars lack the 09:15 bar or recent bars."""
    if session_date < now_ist.date():
        # Historical/replay date: fetch from REST if WS DB has no 09:15 bar.
        return not any(
            b["timestamp"].hour == 9 and b["timestamp"].minute == 15 for b in ws_bars
        )
    if (now_ist.hour, now_ist.minute) < (9, 16):
        return False
    has_0915 = any(b["timestamp"].hour == 9 and b["timestamp"].minute == 15 for b in ws_bars)
    if not has_0915:
        return True
    # Check if latest WS bar is lagging more than 2 minutes during market hours.
    if (now_ist.hour, now_ist.minute) <= (15, 31) and ws_bars:
        last_ms = ws_bars[-1]["timestamp"]
        if (now_ist - last_ms) > timedelta(minutes=2, seconds=30):
            return True
    return False


def run_1m_cycle(
    *,
    trade_date: Optional[date] = None,
    allow_rest_fallback: bool = True,
) -> Dict[str, Any]:
    """Fetch latest WS LTP + 1m candles, evaluate ARMED / READY BUY / READY SELL, persist."""
    ensure_tables()
    if not _cycle_lock.acquire(blocking=False):
        return {"ok": True, "skipped": True, "reason": "cycle already running"}

    now = _now_ist()
    td = trade_date or _today_ist()
    try:
        all_rows = list_stocks_for_date(td, filtered_only=True)
        # Skip INVALID symbols — no further data pull or computation.
        rows = [r for r in all_rows if r.get("signal_stage") != STAGE_INVALID]
        if not rows:
            info = {"ok": True, "trade_date": td.isoformat(), "evaluated": 0, "at": now.isoformat()}
            _last_cycle.update(info)
            return info

        from backend.services.upstox_market_feed import (
            get_ws_1m_candles_in_memory,
            get_ws_feed_row,
        )

        # Resolve any missing instrument keys.
        missing_syms = [r["symbol"] for r in rows if not r.get("instrument_key")]
        resolved = resolve_equity_keys(missing_syms) if missing_syms else {}

        iks: List[str] = []
        ik_by_sym: Dict[str, Optional[str]] = {}
        for r in rows:
            ik = _normalize_ik(r.get("instrument_key") or resolved.get(r["symbol"]))
            ik_by_sym[r["symbol"]] = ik
            if ik and ik not in iks:
                iks.append(ik)

        db_1m_by_ik = _fetch_ws_1m_from_db(iks, td)
        badges = sector_badges_for_symbols(r["symbol"] for r in rows)

        # Read WS LTPs first; collect keys needing REST quote fallback.
        ltp_by_ik: Dict[str, Tuple[float, datetime]] = {}
        missing_ltp_iks: List[str] = []
        for ik in iks:
            ws_row = get_ws_feed_row(ik)
            if ws_row and ws_row.get("ltp") is not None and float(ws_row["ltp"]) > 0:
                ltp_by_ik[ik] = (float(ws_row["ltp"]), now)
            else:
                missing_ltp_iks.append(ik)

        ux = None
        if allow_rest_fallback and missing_ltp_iks:
            try:
                ux = _upstox_service()
                quotes = ux.get_market_quotes_batch_by_keys(missing_ltp_iks) or {}
                for q_ik, q_val in quotes.items():
                    nik = _normalize_ik(q_ik)
                    if not nik or not isinstance(q_val, dict):
                        continue
                    lp = q_val.get("last_price") or q_val.get("ltp")
                    if lp is not None and float(lp) > 0:
                        ltp_by_ik[nik] = (float(lp), now)
            except Exception:
                logger.debug("kairos REST batch quote fallback failed", exc_info=True)

        updates: List[Dict[str, Any]] = []
        rest_fetches = 0
        for r in rows:
            sym = r["symbol"]
            ik = ik_by_sym.get(sym)
            ws_mem = get_ws_1m_candles_in_memory(ik, td) if ik else []
            ws_db = db_1m_by_ik.get(ik, []) if ik else []
            ws_combined = _merge_1m_candles(ws_mem, ws_db, [])

            rest_bars: List[Dict[str, Any]] = []
            if (
                allow_rest_fallback
                and ik
                and _needs_rest_1m_fallback(ws_combined, session_date=td, now_ist=now)
            ):
                try:
                    if ux is None:
                        ux = _upstox_service()
                    fetched = ux.get_historical_candles_by_instrument_key(
                        ik,
                        interval="minutes/1",
                        days_back=1,
                        range_end_date=td,
                    )
                    if fetched:
                        rest_bars = fetched
                        rest_fetches += 1
                except Exception:
                    logger.debug("kairos REST 1m fallback failed %s", sym, exc_info=True)

            all_bars = _merge_1m_candles(ws_mem, ws_db, rest_bars)
            ev = evaluate_1m_momentum(
                r["bias"],
                all_bars,
                session_date=td,
                now_ist=now,
                existing_state=r,
            )

            ltp_val = None
            ltp_at = None
            if ik and ik in ltp_by_ik:
                ltp_val, ltp_at = ltp_by_ik[ik]
            elif all_bars:
                ltp_val = float(all_bars[-1]["close"])
                ltp_at = now

            sec = badges.get(sym) or {}
            updates.append(
                {
                    "symbol": sym,
                    "instrument_key": ik,
                    "sector_badge": sec.get("sector_badge"),
                    "sector_label": sec.get("sector_label"),
                    "ltp": ltp_val,
                    "last_price_at": ltp_at,
                    **ev,
                }
            )

        update_stock_live_states(td, updates)
        newly_invalid = sum(1 for u in updates if u.get("signal_stage") == STAGE_INVALID)
        if newly_invalid:
            try:
                arm_kairos_ws(trade_date=td)
            except Exception:
                logger.debug("kairos WS re-arm after invalidation failed", exc_info=True)
        info = {
            "ok": True,
            "trade_date": td.isoformat(),
            "evaluated": len(updates),
            "newly_invalid": newly_invalid,
            "rest_fallbacks": rest_fetches,
            "at": now.isoformat(),
            "error": None,
        }
        _last_cycle.update(info)
        return info
    except Exception as exc:
        logger.exception("kairos run_1m_cycle failed")
        info = {"ok": False, "error": str(exc)[:300], "at": now.isoformat()}
        _last_cycle.update(info)
        return info
    finally:
        _cycle_lock.release()


def process_csv_upload(
    *,
    raw_bytes: bytes,
    filename: str,
    trade_date: Optional[date] = None,
    uploaded_by: Optional[int] = None,
) -> Dict[str, Any]:
    """Parse CSV, store in DB, resolve keys + sector badges, arm priority WS, run initial eval."""
    ensure_tables()
    td = trade_date or _today_ist()
    parsed = parse_preopen_csv(raw_bytes)

    filtered_syms = [r["symbol"] for r in parsed if r["bias"] in (BIAS_BULLISH, BIAS_BEARISH)]
    eq_keys = resolve_equity_keys(filtered_syms)
    badges = sector_badges_for_symbols(filtered_syms)

    for r in parsed:
        sym = r["symbol"]
        if r["bias"] in (BIAS_BULLISH, BIAS_BEARISH):
            r["instrument_key"] = eq_keys.get(sym)
            sec = badges.get(sym) or {}
            r["sector_badge"] = sec.get("sector_badge")
            r["sector_label"] = sec.get("sector_label")

    upload_meta = save_upload_batch(
        trade_date=td,
        filename=filename,
        rows=parsed,
        uploaded_by=uploaded_by,
    )

    # Immediately arm Upstox WS with top priority when filtered symbols exist.
    ws_arm = arm_kairos_ws(trade_date=td)

    # If market already opened (or testing after hours), evaluate 1m candles immediately.
    now = _now_ist()
    cycle = None
    if td < now.date() or (now.hour, now.minute) >= (9, 15):
        cycle = run_1m_cycle(trade_date=td, allow_rest_fallback=True)

    payload = get_live_payload(trade_date=td)
    payload["upload_result"] = {
        "upload": upload_meta,
        "ws_arm": ws_arm,
        "initial_cycle": cycle,
    }
    return payload


def get_live_payload(*, trade_date: Optional[date] = None) -> Dict[str, Any]:
    """Build Live Trade payload with Bullish (left) & Bearish (right) tables sorted by QTY RATIO desc."""
    ensure_tables()
    now = _now_ist()
    td = trade_date or _today_ist()
    upload = get_latest_upload(td)
    rows = list_stocks_for_date(td, filtered_only=True)
    latest_td = get_latest_trade_date()

    # Live WS LTP overlay + fresh sector badges (cached in sector_movers).
    try:
        from backend.services.upstox_market_feed import feed_status, get_ws_feed_row

        ws_diag = feed_status()
    except Exception:
        get_ws_feed_row = lambda _ik: None  # noqa: E731
        ws_diag = {}

    live_badges = sector_badges_for_symbols(r["symbol"] for r in rows) if rows else {}

    bullish: List[Dict[str, Any]] = []
    bearish: List[Dict[str, Any]] = []
    for r in rows:
        item = dict(r)
        ik = item.get("instrument_key")
        if ik and item.get("signal_stage") != STAGE_INVALID:
            ws_row = get_ws_feed_row(ik)
            if ws_row and ws_row.get("ltp") is not None and float(ws_row["ltp"]) > 0:
                item["ltp"] = float(ws_row["ltp"])
                item["ltp_source"] = "ws"
        sym = item["symbol"]
        if sym in live_badges:
            item["sector_badge"] = live_badges[sym].get("sector_badge")
            item["sector_label"] = live_badges[sym].get("sector_label")
        if item.get("bias") == BIAS_BULLISH:
            bullish.append(item)
        elif item.get("bias") == BIAS_BEARISH:
            bearish.append(item)

    # Active rows on top (QTY RATIO desc); INVALID rows moved to the bottom (also QTY RATIO desc).
    def _sort_key(x: Dict[str, Any]) -> Tuple[int, int, float, str]:
        return (
            1 if x.get("signal_stage") == STAGE_INVALID else 0,
            0 if x.get("qty_ratio_infinite") else 1,
            -float(x.get("qty_ratio") or 0.0),
            str(x.get("symbol") or ""),
        )

    bullish.sort(key=_sort_key)
    bearish.sort(key=_sort_key)

    all_filtered = bullish + bearish
    n_armed = sum(1 for x in all_filtered if x.get("signal_stage") == STAGE_ARMED)
    n_ready_buy = sum(1 for x in bullish if x.get("signal_stage") == STAGE_READY_BUY)
    n_ready_sell = sum(1 for x in bearish if x.get("signal_stage") == STAGE_READY_SELL)

    provider_keys = (ws_diag.get("provider_keys") or {}).get(PRIORITY_PROVIDER_NAME, 0)

    return {
        "ok": True,
        "trade_date": td.isoformat(),
        "latest_trade_date": latest_td.isoformat() if latest_td else None,
        "upload": upload,
        "bullish": bullish,
        "bearish": bearish,
        "counts": {
            "bullish": len(bullish),
            "bearish": len(bearish),
            "armed": n_armed,
            "ready_buy": n_ready_buy,
            "ready_sell": n_ready_sell,
        },
        "ws": {
            "thread_alive": bool(ws_diag.get("thread_alive")),
            "kairos_keys": int(provider_keys or 0),
            "priority": PRIORITY_PROVIDER_NAME in (ws_diag.get("priority_providers") or []),
            "priority_lock_active": ws_diag.get("priority_lock_provider") == PRIORITY_PROVIDER_NAME,
            "last_arm": dict(_last_ws_arm),
        },
        "last_cycle": dict(_last_cycle),
        "server_time": now.isoformat(),
    }


def get_status() -> Dict[str, Any]:
    from backend.services.upstox_market_feed import feed_status

    return {
        "ok": True,
        "ws": feed_status(),
        "last_arm": dict(_last_ws_arm),
        "last_cycle": dict(_last_cycle),
        "server_time": _now_ist().isoformat(),
    }
