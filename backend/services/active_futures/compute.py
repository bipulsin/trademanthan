"""Pure Active Futures math: % vs open, filters, sort, sector stars, daily trend, RVOL."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

PIVOT_LEFT = 3
PIVOT_RIGHT = 3
MIN_DAILY_CANDLES = 100
GAINER_MIN = 1.0
LOSER_MAX = -1.0
SECTOR_STAR_N = 3

TREND_UP = "up"
TREND_DOWN = "down"
TREND_FLAT = "flat"
EMA_FAST = 20
EMA_SLOW = 50

STATE_UP = "UP"
STATE_DOWN = "DOWN"

# 15m RVOL / glow (mirrored in frontend AF_CONFIG for display tuning)
RVOL_LOOKBACK_DAYS = 10
RVOL_MIN_DAYS = 3
RVOL_GLOW_PCT = 120.0
BAR_MINUTES_15 = 15


def pct_change_from_open(ltp: Any, today_open: Any) -> Optional[float]:
    """% Change vs today's futures open. None if open/LTP missing or open is 0."""
    try:
        px = float(ltp)
        op = float(today_open)
    except (TypeError, ValueError):
        return None
    if op == 0 or px != px or op != op:  # NaN
        return None
    if px <= 0:
        return None
    return (px - op) / op * 100.0


def format_pct_change(pct: float) -> str:
    return f"{pct:+.2f}%"


def is_gainer(pct: Optional[float]) -> bool:
    return pct is not None and pct > GAINER_MIN


def is_loser(pct: Optional[float]) -> bool:
    return pct is not None and pct < LOSER_MAX


def sort_gainers(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return sorted(rows, key=lambda r: float(r.get("pct_change") or 0.0), reverse=True)


def sort_losers(rows: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return sorted(rows, key=lambda r: float(r.get("pct_change") or 0.0))


def split_gainers_losers(
    rows: Sequence[Dict[str, Any]],
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    gainers = sort_gainers([r for r in rows if is_gainer(_row_pct(r))])
    losers = sort_losers([r for r in rows if is_loser(_row_pct(r))])
    return gainers, losers


def _row_pct(row: Dict[str, Any]) -> Optional[float]:
    v = row.get("pct_change")
    if v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def sector_averages(rows: Sequence[Dict[str, Any]]) -> Dict[str, float]:
    """Simple average of % Change of ALL valid stock futures in each sector."""
    buckets: Dict[str, List[float]] = {}
    for row in rows:
        pct = _row_pct(row)
        if pct is None:
            continue
        sector = str(row.get("sector") or "").strip() or "Unassigned"
        buckets.setdefault(sector, []).append(pct)
    return {sec: sum(vals) / len(vals) for sec, vals in buckets.items() if vals}


def sector_stars(averages: Dict[str, float], n: int = SECTOR_STAR_N) -> Dict[str, str]:
    """
    Green star: one of top N sectors with a positive average.
    Red star: one of bottom N sectors with a negative average.
    """
    positive = sorted(
        ((s, v) for s, v in averages.items() if v > 0),
        key=lambda kv: kv[1],
        reverse=True,
    )
    negative = sorted(
        ((s, v) for s, v in averages.items() if v < 0),
        key=lambda kv: kv[1],
    )
    out: Dict[str, str] = {}
    for sec, _ in positive[:n]:
        out[sec] = "green"
    for sec, _ in negative[:n]:
        out[sec] = "red"
    return out


def apply_sector_stars(rows: List[Dict[str, Any]]) -> Dict[str, Any]:
    avgs = sector_averages(rows)
    stars = sector_stars(avgs)
    for row in rows:
        sec = str(row.get("sector") or "").strip() or "Unassigned"
        row["sector_avg"] = avgs.get(sec)
        row["sector_star"] = stars.get(sec)
    ranked = sorted(avgs.items(), key=lambda kv: kv[1], reverse=True)
    return {
        "averages": avgs,
        "stars": stars,
        "ranked": [{"sector": s, "avg": v, "star": stars.get(s)} for s, v in ranked],
    }


def _ohlc_series(candles: Sequence[Dict[str, Any]]) -> Tuple[List[float], List[float], List[float]]:
    highs: List[float] = []
    lows: List[float] = []
    closes: List[float] = []
    for c in candles:
        try:
            highs.append(float(c["high"]))
            lows.append(float(c["low"]))
            closes.append(float(c.get("close") or 0))
        except (TypeError, ValueError, KeyError):
            continue
    return highs, lows, closes


def is_pivot_high(highs: Sequence[float], idx: int, left: int = PIVOT_LEFT, right: int = PIVOT_RIGHT) -> bool:
    """TradingView ta.pivothigh: strict high vs `left` bars left and `right` bars right."""
    n = len(highs)
    if idx < left or idx + right >= n:
        return False
    h = highs[idx]
    for i in range(idx - left, idx):
        if not (h > highs[i]):
            return False
    for i in range(idx + 1, idx + right + 1):
        if not (h > highs[i]):
            return False
    return True


def is_pivot_low(lows: Sequence[float], idx: int, left: int = PIVOT_LEFT, right: int = PIVOT_RIGHT) -> bool:
    """TradingView ta.pivotlow: strict low vs `left` bars left and `right` bars right."""
    n = len(lows)
    if idx < left or idx + right >= n:
        return False
    lo = lows[idx]
    for i in range(idx - left, idx):
        if not (lo < lows[i]):
            return False
    for i in range(idx + 1, idx + right + 1):
        if not (lo < lows[i]):
            return False
    return True


def completed_daily_candles(
    candles: Sequence[Dict[str, Any]],
    *,
    today_iso: str,
    include_today: bool = False,
) -> List[Dict[str, Any]]:
    """Oldest-first completed daily bars. Drop today's forming candle unless include_today."""
    out: List[Dict[str, Any]] = []
    for c in candles or []:
        day = str(c.get("date") or "")[:10]
        if not day:
            continue
        if day == today_iso and not include_today:
            continue
        if day > today_iso:
            continue
        out.append(c)
    out.sort(key=lambda x: str(x.get("date") or ""))
    # de-dupe by date, last write wins
    by_day: Dict[str, Dict[str, Any]] = {}
    for c in out:
        by_day[str(c.get("date"))[:10]] = c
    return [by_day[k] for k in sorted(by_day)]


def compute_daily_trend(
    candles: Sequence[Dict[str, Any]],
    *,
    min_candles: int = MIN_DAILY_CANDLES,
) -> Dict[str, Any]:
    """
    MTF Trend Table (Daily) on completed candles, oldest → newest.

    Pivot known only 3 bars after it forms. No look-ahead.
    Walk: high > highLevel → UP; else low < lowLevel → DOWN; else keep state.
    """
    highs, lows, _closes = _ohlc_series(candles)
    n = len(highs)
    insufficient = n < min_candles
    high_level: Optional[float] = None
    low_level: Optional[float] = None
    pivot_highs: List[float] = []
    pivot_lows: List[float] = []
    state: Optional[str] = None

    for i in range(n):
        # Pivot at i-RIGHT is confirmed on bar i.
        p = i - PIVOT_RIGHT
        if p >= PIVOT_LEFT:
            if is_pivot_high(highs, p):
                high_level = highs[p]
                pivot_highs.append(highs[p])
            if is_pivot_low(lows, p):
                low_level = lows[p]
                pivot_lows.append(lows[p])
        if high_level is not None and highs[i] > high_level:
            state = STATE_UP
        elif low_level is not None and lows[i] < low_level:
            state = STATE_DOWN

    last_pl = pivot_lows[-1] if pivot_lows else None
    prev_pl = pivot_lows[-2] if len(pivot_lows) >= 2 else None
    last_ph = pivot_highs[-1] if pivot_highs else None
    prev_ph = pivot_highs[-2] if len(pivot_highs) >= 2 else None

    display = TREND_FLAT
    if not insufficient and state == STATE_UP and last_pl is not None and prev_pl is not None and last_pl > prev_pl:
        display = TREND_UP
    elif not insufficient and state == STATE_DOWN and last_ph is not None and prev_ph is not None and last_ph < prev_ph:
        display = TREND_DOWN

    return {
        "trend": display,
        "state": state,
        "high_level": high_level,
        "low_level": low_level,
        "pivot_highs": pivot_highs[-4:],
        "pivot_lows": pivot_lows[-4:],
        "last_pivot_high": last_ph,
        "prev_pivot_high": prev_ph,
        "last_pivot_low": last_pl,
        "prev_pivot_low": prev_pl,
        "candle_count": n,
        "insufficient": insufficient or n == 0,
    }


def _closes(candles: Sequence[Dict[str, Any]]) -> List[float]:
    closes: List[float] = []
    for c in candles or []:
        try:
            px = float(c.get("close"))
        except (TypeError, ValueError, AttributeError):
            continue
        if px == px and px > 0:
            closes.append(px)
    return closes


def ema_last(closes: Sequence[float], period: int) -> Optional[float]:
    """Last EMA value. Seeded with the SMA of the first `period` closes."""
    if period <= 0 or len(closes) < period:
        return None
    ema = sum(float(x) for x in closes[:period]) / float(period)
    k = 2.0 / (period + 1.0)
    for px in closes[period:]:
        ema = float(px) * k + ema * (1.0 - k)
    return ema


def attach_ema_fields(
    details: Dict[str, Any],
    candles: Sequence[Dict[str, Any]],
) -> Dict[str, Any]:
    """Daily EMA20 / EMA50 from the same completed closes used for the trend."""
    closes = _closes(candles)
    details["ema20"] = ema_last(closes, EMA_FAST)
    details["ema50"] = ema_last(closes, EMA_SLOW)
    details["ema_close"] = closes[-1] if closes else None
    details["ema_bars"] = len(closes)
    return details


def _finite(value: Any) -> Optional[float]:
    try:
        n = float(value)
    except (TypeError, ValueError):
        return None
    if n != n:
        return None
    return n


def aligned_trend(row: Dict[str, Any]) -> str:
    """
    Daily trend used by the Trend aligned filter.

    Up and down stay as the current pivot classification. Sideways names only
    are rechecked: EMA20 above EMA50 and price above EMA20 → up; the reverse → down.
    """
    trend = str((row or {}).get("trend") or TREND_FLAT)
    if trend == TREND_UP or trend == TREND_DOWN:
        return trend
    ema20 = _finite((row or {}).get("ema20"))
    ema50 = _finite((row or {}).get("ema50"))
    price = _finite((row or {}).get("ltp"))
    if price is None:
        price = _finite((row or {}).get("ema_close"))
    if ema20 is None or ema50 is None or price is None:
        return TREND_FLAT
    if ema20 > ema50 and price > ema20:
        return TREND_UP
    if ema20 < ema50 and price < ema20:
        return TREND_DOWN
    return TREND_FLAT


def trend_aligned_for_panel(row: Dict[str, Any], panel: str) -> bool:
    """Gainers keep up or sideways. Losers keep down or sideways."""
    bias = aligned_trend(row)
    if panel == "gain":
        return bias != TREND_DOWN
    if panel == "lose":
        return bias != TREND_UP
    return True


COLOR_GREEN = "green"
COLOR_RED = "red"


def candle_color(open_px: Any, close_px: Any) -> Optional[str]:
    """Green if close > open, red if close < open, None for doji/invalid."""
    try:
        o = float(open_px)
        c = float(close_px)
    except (TypeError, ValueError):
        return None
    if o != o or c != c:  # NaN
        return None
    if c > o:
        return COLOR_GREEN
    if c < o:
        return COLOR_RED
    return None


def continuous_last_candle_run(
    candles: Sequence[Dict[str, Any]],
    *,
    oldest_first: bool = True,
) -> Dict[str, Any]:
    """
    Count the run of most recent continuous same-color candles.

    Walks from the latest candle backward until color changes.
    Doji / unchanged (close == open) breaks the streak (neither green nor red).
    Empty / no clear last color → count 0 and null label.
    """
    empty = {"color": None, "count": 0, "label": None}
    if not candles:
        return empty
    bars = list(candles) if oldest_first else list(reversed(candles))
    last_color = candle_color(bars[-1].get("open"), bars[-1].get("close"))
    if last_color is None:
        return empty
    count = 1
    for i in range(len(bars) - 2, -1, -1):
        c = candle_color(bars[i].get("open"), bars[i].get("close"))
        if c != last_color:
            break
        count += 1
    label = f"🔥{count}" if last_color == COLOR_GREEN else f"🔴{count}"
    return {"color": last_color, "count": count, "label": label}


def apply_candle_run(row: Dict[str, Any], run: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Attach candle_run_* fields to a row (mutates and returns)."""
    r = run or continuous_last_candle_run([])
    row["candle_run_color"] = r.get("color")
    row["candle_run_count"] = int(r.get("count") or 0)
    row["candle_run_label"] = r.get("label")
    return row


def floor_15m_ist(ts: datetime) -> datetime:
    """Floor to NSE-aligned 15m boundary (09:15, 09:30, 09:45, …)."""
    m = (int(ts.minute) // BAR_MINUTES_15) * BAR_MINUTES_15
    return ts.replace(minute=m, second=0, microsecond=0)


def tod_hhmm(ts: datetime) -> str:
    floored = floor_15m_ist(ts)
    return f"{floored.hour:02d}:{floored.minute:02d}"


def resample_5m_to_15m(candles: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Aggregate 5m OHLCV into session-aligned 15m bars (09:15, 09:30, …).
    Timestamps are bar starts. Volume is summed.
    """
    buckets: Dict[str, List[Dict[str, Any]]] = {}
    order: List[str] = []
    for c in candles or []:
        ts = c.get("timestamp")
        if not isinstance(ts, datetime):
            continue
        key_dt = floor_15m_ist(ts)
        key = key_dt.isoformat()
        if key not in buckets:
            buckets[key] = []
            order.append(key)
        buckets[key].append(c)
    out: List[Dict[str, Any]] = []
    for key in order:
        rows = buckets[key]
        if not rows:
            continue
        rows_sorted = sorted(rows, key=lambda x: x["timestamp"])
        first, last = rows_sorted[0], rows_sorted[-1]
        try:
            highs = [float(r.get("high") or 0) for r in rows_sorted]
            lows = [float(r.get("low") or 0) for r in rows_sorted]
            vols = [float(r.get("volume") or 0) for r in rows_sorted]
            out.append(
                {
                    "timestamp": floor_15m_ist(rows_sorted[0]["timestamp"]),
                    "open": float(first.get("open") or 0),
                    "high": max(highs) if highs else 0.0,
                    "low": min(lows) if lows else 0.0,
                    "close": float(last.get("close") or 0),
                    "volume": float(sum(vols)),
                }
            )
        except (TypeError, ValueError):
            continue
    out.sort(key=lambda x: x["timestamp"])
    return out


def compute_slot_rvol(
    last_volume: Any,
    avg_volume: Any,
) -> Optional[float]:
    """RVOL% = last completed 15m slot volume / same-TOD average × 100."""
    try:
        last_v = float(last_volume)
        avg_v = float(avg_volume)
    except (TypeError, ValueError):
        return None
    if avg_v <= 0 or last_v != last_v or avg_v != avg_v:
        return None
    return (last_v / avg_v) * 100.0


def build_tod_volume_averages(
    candles: Sequence[Dict[str, Any]],
    *,
    session: Any,
    lookback_days: int = RVOL_LOOKBACK_DAYS,
    min_days: int = RVOL_MIN_DAYS,
    prior_dates: Optional[Sequence[Any]] = None,
) -> Dict[str, Any]:
    """
    Average volume per 15m time-of-day over prior trading days (exclude session day).

    ``prior_dates`` should be oldest→newest prior sessions (up to lookback_days).
    If omitted, every distinct date in ``candles`` before ``session`` is used (capped).
    """
    session_d = session if hasattr(session, "isoformat") else session
    by_day: Dict[Any, Dict[str, float]] = {}
    for c in candles or []:
        ts = c.get("timestamp")
        if not isinstance(ts, datetime):
            continue
        d = ts.date()
        if d >= session_d:
            continue
        tod = tod_hhmm(ts)
        try:
            vol = float(c.get("volume") or 0)
        except (TypeError, ValueError):
            vol = 0.0
        by_day.setdefault(d, {})[tod] = vol

    if prior_dates is not None:
        priors = list(prior_dates)[-int(lookback_days) :]
    else:
        priors = sorted(by_day.keys())[-int(lookback_days) :]

    tod_vols: Dict[str, List[float]] = {}
    days_with_data = 0
    for d in priors:
        day_map = by_day.get(d)
        if not day_map:
            continue
        days_with_data += 1
        for tod, vol in day_map.items():
            tod_vols.setdefault(tod, []).append(float(vol))

    averages: Dict[str, float] = {}
    counts: Dict[str, int] = {}
    for tod, vols in tod_vols.items():
        if len(vols) >= int(min_days):
            averages[tod] = sum(vols) / float(len(vols))
            counts[tod] = len(vols)

    return {
        "averages": averages,
        "counts": counts,
        "prior_days_requested": len(priors),
        "prior_days_with_data": days_with_data,
        "min_days": int(min_days),
    }


def apply_rvol(row: Dict[str, Any], info: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Attach rvol_* / day_volume fields (mutates and returns)."""
    info = info or {}
    rvol = info.get("rvol")
    row["rvol"] = None if rvol is None else round(float(rvol), 1)
    row["rvol_days"] = int(info.get("rvol_days") or 0)
    row["rvol_slot_volume"] = info.get("rvol_slot_volume")
    row["rvol_avg_volume"] = info.get("rvol_avg_volume")
    row["day_volume"] = info.get("day_volume")
    row["rvol_tod"] = info.get("rvol_tod")
    return row


def row_qualifies_glow(
    row: Dict[str, Any],
    *,
    panel: str,
    rvol_threshold: float = RVOL_GLOW_PCT,
) -> bool:
    """
    Yellow-glow row: Daily Trend aligned + RVOL > threshold + top sector star.

    Gainers: trend up + green star. Losers: trend down + red star.
    Uses the same ``sector_star`` field as the Sector column (single source of truth).
    """
    try:
        rvol = float(row.get("rvol")) if row.get("rvol") is not None else None
    except (TypeError, ValueError):
        rvol = None
    if rvol is None or rvol <= float(rvol_threshold):
        return False
    trend = str(row.get("trend") or "")
    star = row.get("sector_star")
    if panel == "gain":
        return trend == TREND_UP and star == "green"
    if panel == "lose":
        return trend == TREND_DOWN and star == "red"
    return False


def weighted_sort_score(
    row: Dict[str, Any],
    *,
    panel: str,
    pct_cap: float = 5.0,
    pct_pts: float = 30.0,
    star_pts: float = 20.0,
    trend_pts: float = 20.0,
    rvol_cap: float = 300.0,
    rvol_pts: float = 20.0,
    streak_cap: float = 6.0,
    streak_pts: float = 10.0,
) -> Dict[str, Any]:
    """Weighted rank score (highest first). Losers mirror with direction flipped."""
    try:
        pct = float(row.get("pct_change"))
    except (TypeError, ValueError):
        pct = 0.0
    mag = abs(pct)
    f_pct = min(mag, pct_cap) / pct_cap * pct_pts if pct_cap else 0.0

    star = row.get("sector_star")
    want_star = "green" if panel == "gain" else "red"
    f_star = star_pts if star == want_star else 0.0

    trend = str(row.get("trend") or "")
    want_trend = TREND_UP if panel == "gain" else TREND_DOWN
    f_trend = trend_pts if trend == want_trend else 0.0

    try:
        rvol = float(row.get("rvol")) if row.get("rvol") is not None else 0.0
    except (TypeError, ValueError):
        rvol = 0.0
    f_rvol = min(max(rvol, 0.0), rvol_cap) / rvol_cap * rvol_pts if rvol_cap else 0.0

    try:
        streak = float(row.get("candle_run_count") or 0)
    except (TypeError, ValueError):
        streak = 0.0
    # Only count streak when color matches panel direction
    color = row.get("candle_run_color")
    want_color = "green" if panel == "gain" else "red"
    if color != want_color:
        streak = 0.0
    f_streak = min(streak, streak_cap) / streak_cap * streak_pts if streak_cap else 0.0

    total = f_pct + f_star + f_trend + f_rvol + f_streak
    return {
        "score": round(total, 4),
        "pct": round(f_pct, 4),
        "star": round(f_star, 4),
        "trend": round(f_trend, 4),
        "rvol": round(f_rvol, 4),
        "streak": round(f_streak, 4),
        "pct_change": pct,
    }


def sort_by_weighted_score(
    rows: Sequence[Dict[str, Any]],
    *,
    panel: str,
) -> List[Dict[str, Any]]:
    """Highest score first; tie-break |%chg| then symbol A–Z."""

    def key(r: Dict[str, Any]) -> Tuple[float, float, str]:
        sc = weighted_sort_score(r, panel=panel)
        try:
            pct = abs(float(r.get("pct_change") or 0))
        except (TypeError, ValueError):
            pct = 0.0
        sym = str(r.get("symbol") or "")
        return (-float(sc["score"]), -pct, sym)

    return sorted(rows, key=key)


def build_row(
    *,
    symbol: str,
    sector: str,
    ltp: Any,
    today_open: Any,
    trend: Optional[Dict[str, Any]] = None,
    future_symbol: str = "",
    instrument_key: str = "",
) -> Optional[Dict[str, Any]]:
    pct = pct_change_from_open(ltp, today_open)
    if pct is None:
        return None
    t = trend or {}
    return {
        "symbol": symbol,
        "sector": (sector or "").strip() or "Unassigned",
        "ltp": round(float(ltp), 2),
        "today_open": round(float(today_open), 2),
        "pct_change": round(pct, 4),
        "pct_display": format_pct_change(pct),
        "trend": t.get("trend") or TREND_FLAT,
        "trend_state": t.get("state"),
        "ema20": t.get("ema20"),
        "ema50": t.get("ema50"),
        "ema_close": t.get("ema_close"),
        "ema_bars": int(t.get("ema_bars") or 0),
        "future_symbol": future_symbol,
        "instrument_key": instrument_key,
        "sector_star": None,
        "sector_avg": None,
        "candle_run_color": None,
        "candle_run_count": 0,
        "candle_run_label": None,
        "rvol": None,
        "rvol_days": 0,
        "rvol_slot_volume": None,
        "rvol_avg_volume": None,
        "day_volume": None,
        "rvol_tod": None,
    }


def attach_gainers_losers(rows: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    material = list(rows)
    sector_info = apply_sector_stars(material)
    gainers, losers = split_gainers_losers(material)
    return {
        "rows": material,
        "gainers": gainers,
        "losers": losers,
        "gainer_count": len(gainers),
        "loser_count": len(losers),
        "sectors": sector_info,
    }
