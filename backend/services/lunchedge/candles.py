"""Historical equity candle loader for LunchEdge (Upstox primary, OpenAlgo optional)."""

from __future__ import annotations

import logging
import os
from datetime import date, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import pytz

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")

_CACHE: Dict[Tuple[str, ...], List[Dict[str, Any]]] = {}
_EQ_KEY_CACHE: Dict[str, Optional[str]] = {}
_FUT_KEY_CACHE: Dict[str, Optional[str]] = {}


def _load_dotenv_keys() -> Dict[str, str]:
    out: Dict[str, str] = {}
    for candidate in (Path(".env"), Path("/Users/bipulsahay/TradeManthan/.env"), Path("/app/.env")):
        if not candidate.exists():
            continue
        for line in candidate.read_text(encoding="utf-8", errors="ignore").splitlines():
            s = line.strip()
            if not s or s.startswith("#") or "=" not in s:
                continue
            k, v = s.split("=", 1)
            out[k.strip()] = v.strip().strip('"').strip("'")
    return out


@lru_cache(maxsize=1)
def _openalgo_client():
    keys = _load_dotenv_keys()
    api_key = os.getenv("OPENALGO_API_KEY") or keys.get("OPENALGO_API_KEY")
    host = (
        os.getenv("OPENALGO_HOST")
        or os.getenv("OPENALGO_API_HOST")
        or keys.get("OPENALGO_HOST")
        or keys.get("OPENALGO_API_HOST")
        or "https://algo.tradewithcto.com"
    )
    if not api_key:
        raise RuntimeError("OPENALGO_API_KEY not configured")
    from openalgo import api as openalgo_api

    return openalgo_api(api_key=api_key, host=host)


def _upstox_service():
    from backend.config import settings
    from backend.services.upstox_service import UpstoxService

    return UpstoxService(settings.UPSTOX_API_KEY, settings.UPSTOX_API_SECRET)


def resolve_equity_instrument_key(symbol: str) -> Optional[str]:
    """Resolve NSE equity Upstox instrument key (``NSE_EQ|…``)."""
    sym = str(symbol or "").strip().upper()
    if not sym:
        return None
    if sym in _EQ_KEY_CACHE:
        return _EQ_KEY_CACHE[sym]

    ik: Optional[str] = None
    try:
        from sqlalchemy import text

        from backend.database import SessionLocal

        db = SessionLocal()
        try:
            row = db.execute(
                text(
                    """
                    SELECT TRIM(stock_instrument_key) AS ik
                    FROM arbitrage_master
                    WHERE UPPER(TRIM(stock)) = :sym
                      AND stock_instrument_key IS NOT NULL
                      AND TRIM(stock_instrument_key) <> ''
                    LIMIT 1
                    """
                ),
                {"sym": sym},
            ).mappings().first()
            if row and row.get("ik"):
                cand = str(row["ik"]).strip().replace(":", "|")
                if cand.upper().startswith("NSE_EQ|"):
                    ik = cand
        finally:
            db.close()
    except Exception:
        logger.debug("arbitrage_master equity key lookup failed for %s", sym, exc_info=True)

    if not ik:
        try:
            cand = _upstox_service().get_instrument_key(sym)
            if cand:
                cand = str(cand).strip().replace(":", "|")
                if "|" in cand:
                    ik = cand
        except Exception:
            logger.debug("Upstox get_instrument_key failed for %s", sym, exc_info=True)

    _EQ_KEY_CACHE[sym] = ik
    return ik


def resolve_futures_instrument_key(symbol: str) -> Optional[str]:
    """Resolve near-month NSE_FO futures instrument key for LunchEdge OHLC."""
    sym = str(symbol or "").strip().upper()
    if not sym:
        return None
    if sym in _FUT_KEY_CACHE:
        return _FUT_KEY_CACHE[sym]

    ik: Optional[str] = None
    try:
        from backend.services.chart_instrument_resolver import resolve_chart_instrument

        meta = resolve_chart_instrument(sym, "FUT")
        cand = str(meta.get("instrument_key") or "").strip().replace(":", "|")
        if cand.upper().startswith("NSE_FO|"):
            ik = cand
    except Exception:
        logger.debug("futures instrument resolve failed for %s", sym, exc_info=True)

    _FUT_KEY_CACHE[sym] = ik
    return ik


def _interval_to_upstox(interval: str) -> str:
    raw = str(interval or "5m").strip().lower()
    mapping = {
        "1m": "minutes/1",
        "5m": "minutes/5",
        "10m": "minutes/10",
        "15m": "minutes/15",
        "30m": "minutes/30",
        "1h": "hours/1",
        "minutes/1": "minutes/1",
        "minutes/5": "minutes/5",
        "minutes/10": "minutes/10",
        "minutes/15": "minutes/15",
        "minutes/30": "minutes/30",
        "hours/1": "hours/1",
    }
    return mapping.get(raw, "minutes/5")


def _to_ist(ts: Any) -> Optional[datetime]:
    if ts is None:
        return None
    if isinstance(ts, datetime):
        dt = ts
    else:
        if hasattr(ts, "to_pydatetime"):
            try:
                dt = ts.to_pydatetime()
            except Exception:
                dt = None
            if not isinstance(dt, datetime):
                dt = None
        else:
            dt = None
        if dt is None:
            s = str(ts).strip()
            try:
                dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
            except ValueError:
                return None
    if dt.tzinfo is None:
        return IST.localize(dt)
    return dt.astimezone(IST)


def _normalize_bars(raw_rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for r in raw_rows or []:
        if not isinstance(r, dict):
            continue
        ts = _to_ist(r.get("timestamp") or r.get("time") or r.get("datetime"))
        if ts is None:
            continue
        try:
            o = float(r["open"])
            h = float(r["high"])
            l = float(r["low"])
            c = float(r["close"])
        except (KeyError, TypeError, ValueError):
            continue
        if min(o, h, l, c) <= 0:
            continue
        vol = 0.0
        try:
            vol = float(r.get("volume") or 0)
        except (TypeError, ValueError):
            vol = 0.0
        out.append(
            {
                "timestamp": ts.replace(second=0, microsecond=0),
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": vol,
            }
        )
    by_ts: Dict[datetime, Dict[str, Any]] = {}
    for b in out:
        by_ts[b["timestamp"]] = b
    bars = [by_ts[k] for k in sorted(by_ts.keys())]

    if bars:
        hours = [b["timestamp"].hour for b in bars]
        if sum(1 for h in hours if h < 9) > len(hours) * 0.6:
            fixed = []
            for b in bars:
                naive = b["timestamp"].replace(tzinfo=None)
                true_ist = pytz.UTC.localize(naive).astimezone(IST)
                fixed.append({**b, "timestamp": true_ist.replace(second=0, microsecond=0)})
            by2 = {b["timestamp"]: b for b in fixed}
            bars = [by2[k] for k in sorted(by2.keys())]
    return bars


def _fetch_upstox_bars(
    symbol: str,
    *,
    start: date,
    end: date,
    interval: str,
    instrument_mode: str = "futures",
) -> List[Dict[str, Any]]:
    mode = str(instrument_mode or "futures").strip().lower()
    if mode in ("equity", "eq", "nse_eq"):
        ik = resolve_equity_instrument_key(symbol)
        if not ik:
            logger.warning("LunchEdge: no NSE_EQ instrument key for %s", symbol)
            return []
    else:
        # Default: near-month futures — matches F&O universe / Upstox futures charts.
        ik = resolve_futures_instrument_key(symbol)
        if not ik:
            logger.warning("LunchEdge: no NSE_FO futures key for %s; falling back to equity", symbol)
            ik = resolve_equity_instrument_key(symbol)
        if not ik:
            logger.warning("LunchEdge: no Upstox instrument key for %s", symbol)
            return []

    ux_interval = _interval_to_upstox(interval)
    days_back = max(2, (end - start).days + 3)
    try:
        from backend.services.upstox_rate_limiter import scheduled_candle_worker

        with scheduled_candle_worker():
            raw = _upstox_service().get_historical_candles_by_instrument_key(
                ik,
                interval=ux_interval,
                days_back=days_back,
                range_end_date=end,
            )
    except Exception:
        logger.exception("Upstox candle fetch failed %s %s", symbol, ik)
        return []

    bars = _normalize_bars(raw or [])
    return [b for b in bars if start <= b["timestamp"].date() <= end]


def _fetch_openalgo_bars(symbol: str, *, start: date, end: date, interval: str) -> List[Dict[str, Any]]:
    client = _openalgo_client()
    start_s = (start - timedelta(days=1)).isoformat()
    end_s = (end + timedelta(days=1)).isoformat()
    try:
        resp = client.history(
            symbol=symbol,
            exchange="NSE",
            interval=interval,
            start_date=start_s,
            end_date=end_s,
        )
    except Exception:
        logger.exception("OpenAlgo history failed %s %s-%s", symbol, start, end)
        return []

    raw: List[Dict[str, Any]] = []
    try:
        import pandas as pd

        if isinstance(resp, pd.DataFrame):
            df = resp.copy()
            if df.index.name or str(df.index.dtype).startswith("datetime") or hasattr(df.index, "to_pydatetime"):
                df = df.reset_index()
                for col in ("timestamp", "datetime", "date", "time", "index"):
                    if col in df.columns:
                        if col != "timestamp":
                            df = df.rename(columns={col: "timestamp"})
                        break
                if "timestamp" not in df.columns and len(df.columns):
                    first = df.columns[0]
                    if first not in ("open", "high", "low", "close", "volume", "oi"):
                        df = df.rename(columns={first: "timestamp"})
            raw = df.to_dict(orient="records")
        elif isinstance(resp, dict):
            data = resp.get("data") or resp.get("candles") or resp.get("bars") or []
            if isinstance(data, pd.DataFrame):
                df = data.reset_index()
                if "timestamp" not in df.columns and len(df.columns):
                    df = df.rename(columns={df.columns[0]: "timestamp"})
                raw = df.to_dict(orient="records")
            elif isinstance(data, dict) and "data" in data:
                data = data["data"]
                raw = data if isinstance(data, list) else []
            elif isinstance(data, list):
                raw = data
        elif isinstance(resp, list):
            raw = resp
    except Exception:
        logger.exception("Failed to coerce OpenAlgo history response for %s", symbol)
        return []

    bars = _normalize_bars(raw)
    return [b for b in bars if start <= b["timestamp"].date() <= end]


def fetch_equity_bars(
    symbol: str,
    *,
    start: date,
    end: date,
    interval: str = "5m",
    provider: str = "upstox",
    instrument_mode: str = "futures",
) -> List[Dict[str, Any]]:
    """Fetch NSE OHLCV bars for [start, end] inclusive.

    Default ``instrument_mode=futures`` uses near-month NSE_FO futures candles
    (aligned with F&O charts). Pass ``equity`` for NSE_EQ cash candles.
    """
    sym = str(symbol or "").strip().upper()
    if not sym:
        return []
    provider = str(provider or "upstox").strip().lower()
    mode = str(instrument_mode or "futures").strip().lower()
    key = (provider, mode, sym, interval, f"{start.isoformat()}_{end.isoformat()}")
    if key in _CACHE:
        return list(_CACHE[key])

    if provider in ("upstox", "ux"):
        bars = _fetch_upstox_bars(
            sym, start=start, end=end, interval=interval, instrument_mode=mode
        )
    elif provider in ("openalgo", "oa"):
        bars = _fetch_openalgo_bars(sym, start=start, end=end, interval=interval)
    else:
        raise ValueError(f"Unsupported data provider: {provider}")

    _CACHE[key] = list(bars)
    return list(bars)


def session_day_ohlc(bars: List[Dict[str, Any]], session: date) -> Optional[Dict[str, float]]:
    day = [b for b in bars if b["timestamp"].date() == session]
    if not day:
        return None
    return {
        "open": float(day[0]["open"]),
        "high": max(float(b["high"]) for b in day),
        "low": min(float(b["low"]) for b in day),
        "close": float(day[-1]["close"]),
        "volume": sum(float(b.get("volume") or 0) for b in day),
    }


def aggregate_range(
    bars: List[Dict[str, Any]],
    *,
    session: date,
    start_hhmm: Tuple[int, int],
    end_hhmm: Tuple[int, int],
) -> Optional[Dict[str, Any]]:
    """Aggregate bars whose timestamps fall in [start, end) on session date (IST)."""
    sh, sm = start_hhmm
    eh, em = end_hhmm
    start_dt = IST.localize(datetime(session.year, session.month, session.day, sh, sm))
    end_dt = IST.localize(datetime(session.year, session.month, session.day, eh, em))
    window = [b for b in bars if start_dt <= b["timestamp"] < end_dt]
    if not window:
        return None
    return {
        "timestamp": start_dt,
        "end": end_dt,
        "open": float(window[0]["open"]),
        "high": max(float(b["high"]) for b in window),
        "low": min(float(b["low"]) for b in window),
        "close": float(window[-1]["close"]),
        "volume": sum(float(b.get("volume") or 0) for b in window),
        "bar_count": len(window),
    }


def bars_in_range(
    bars: List[Dict[str, Any]],
    *,
    session: date,
    start_hhmm: Tuple[int, int],
    end_hhmm: Tuple[int, int],
) -> List[Dict[str, Any]]:
    sh, sm = start_hhmm
    eh, em = end_hhmm
    start_dt = IST.localize(datetime(session.year, session.month, session.day, sh, sm))
    end_dt = IST.localize(datetime(session.year, session.month, session.day, eh, em))
    return [b for b in bars if start_dt <= b["timestamp"] < end_dt]
