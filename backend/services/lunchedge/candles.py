"""Historical equity candle loader for LunchEdge (OpenAlgo primary)."""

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

_CACHE: Dict[Tuple[str, str, str, str], List[Dict[str, Any]]] = {}


def _load_dotenv_keys() -> Dict[str, str]:
    out: Dict[str, str] = {}
    for candidate in (Path(".env"), Path("/Users/bipulsahay/TradeManthan/.env")):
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


def _to_ist(ts: Any) -> Optional[datetime]:
    if ts is None:
        return None
    if isinstance(ts, datetime):
        dt = ts
    else:
        # pandas.Timestamp and similar
        if hasattr(ts, "to_pydatetime"):
            try:
                dt = ts.to_pydatetime()
            except Exception:
                dt = None
            if isinstance(dt, datetime):
                pass
            else:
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
        # OpenAlgo equity history is typically already in IST wall-clock.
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
        # OpenAlgo timestamps for NSE often arrive as UTC (09:15 IST == 03:45 UTC).
        # If localized naive above assumed IST wrongly, detect and shift.
        # Heuristic: if hour < 9 and we expected market hours, try UTC reinterpret.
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
    # Dedup + sort
    by_ts: Dict[datetime, Dict[str, Any]] = {}
    for b in out:
        by_ts[b["timestamp"]] = b
    bars = [by_ts[k] for k in sorted(by_ts.keys())]

    # If bars cluster in pre-market UTC hours (00-08), reinterpret as UTC→IST.
    if bars:
        hours = [b["timestamp"].hour for b in bars]
        if sum(1 for h in hours if h < 9) > len(hours) * 0.6:
            fixed = []
            for b in bars:
                utc = b["timestamp"].replace(tzinfo=pytz.UTC) if b["timestamp"].tzinfo is None else b["timestamp"].astimezone(pytz.UTC)
                # If we localized as IST incorrectly, undo: treat wall clock as UTC.
                naive = b["timestamp"].replace(tzinfo=None)
                true_ist = pytz.UTC.localize(naive).astimezone(IST)
                fixed.append({**b, "timestamp": true_ist.replace(second=0, microsecond=0)})
            by2 = {b["timestamp"]: b for b in fixed}
            bars = [by2[k] for k in sorted(by2.keys())]
    return bars


def fetch_equity_bars(
    symbol: str,
    *,
    start: date,
    end: date,
    interval: str = "5m",
    provider: str = "openalgo",
) -> List[Dict[str, Any]]:
    """Fetch NSE equity OHLCV bars for [start, end] inclusive."""
    sym = str(symbol or "").strip().upper()
    if not sym:
        return []
    key = (provider, sym, interval, f"{start.isoformat()}_{end.isoformat()}")
    if key in _CACHE:
        return list(_CACHE[key])

    bars: List[Dict[str, Any]] = []
    if provider == "openalgo":
        client = _openalgo_client()
        # Pad one calendar day each side for timezone / BTST.
        start_s = (start - timedelta(days=1)).isoformat()
        end_s = (end + timedelta(days=1)).isoformat()
        try:
            resp = client.history(
                symbol=sym,
                exchange="NSE",
                interval=interval,
                start_date=start_s,
                end_date=end_s,
            )
        except Exception:
            logger.exception("OpenAlgo history failed %s %s-%s", sym, start, end)
            resp = None

        raw: List[Dict[str, Any]] = []
        # OpenAlgo Python SDK often returns a pandas DataFrame indexed by timestamp.
        try:
            import pandas as pd

            if isinstance(resp, pd.DataFrame):
                df = resp.copy()
                if df.index.name or str(df.index.dtype).startswith("datetime") or hasattr(df.index, "to_pydatetime"):
                    df = df.reset_index()
                    # Common index column names after reset
                    for col in ("timestamp", "datetime", "date", "time", "index"):
                        if col in df.columns:
                            if col != "timestamp":
                                df = df.rename(columns={col: "timestamp"})
                            break
                    # If still no timestamp, first column after reset is often the index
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
            logger.exception("Failed to coerce OpenAlgo history response for %s", sym)
            raw = []
        bars = _normalize_bars(raw)
        # Keep only requested trading dates (IST).
        bars = [b for b in bars if start <= b["timestamp"].date() <= end]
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
