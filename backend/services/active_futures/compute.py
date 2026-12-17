"""Pure Active Futures math: % vs open, filters, sort, sector stars, daily trend."""

from __future__ import annotations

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

STATE_UP = "UP"
STATE_DOWN = "DOWN"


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
        "future_symbol": future_symbol,
        "instrument_key": instrument_key,
        "sector_star": None,
        "sector_avg": None,
        "candle_run_color": None,
        "candle_run_count": 0,
        "candle_run_label": None,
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
