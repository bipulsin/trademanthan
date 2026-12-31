"""Safe Calendar-NIFTY: a five-leg NIFTY Calendar built from spot, India VIX, and listed expiries.

The button records a journal trade (trade_type CALENDAR, strategy_tag
SAFE_CALENDAR). No broker order is placed.

Expiries come from the Upstox instrument master, so holiday-shifted dates are
the listed ones (26 Jan 2027 Republic Day → 25 Jan 2027 contract):

- weekly sell expiry: the listed NIFTY expiry after the nearest upcoming one
  (``weekly_expiry_skip`` = 1). The monthly contract counts as that week's
  expiry. On 23 Dec 2026 the nearest upcoming expiry is 29 Dec, so the sell
  legs use 5 Jan 2027. On a weekly expiry day the same skip applies.
- next month: the monthly contract after the current front month. The front
  month is the first monthly expiry on or after today, so on 21 Dec 2026 this is
  25 Jan 2027. Once December's monthly has expired (30-31 Dec) the front month
  is January and next month rolls to February.
- late month: from ``late_month_from_day`` (the 20th) onward, the monthly after
  that next-month contract (23 Dec 2026 → 23 Feb 2027). The preview recommends
  late month and the user confirms next month or late month. Weekly sell legs
  stay on the next weekly expiry either way.
"""
from __future__ import annotations

import logging
import threading
import time
from datetime import date, datetime, timedelta
from datetime import time as dtime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from backend.services import multi_leg_options as mlo

logger = logging.getLogger(__name__)

SAFE_CALENDAR_TAG = mlo.SAFE_CALENDAR_TAG
NIFTY_SPOT_KEY = "NSE_INDEX|Nifty 50"
INDIA_VIX_KEY = mlo.INDIA_VIX_KEY

SAFE_CALENDAR_CONFIG: Dict[str, Any] = {
    "instrument": "NIFTY",
    "strike_step": 100,
    "vix_min": 12.0,
    "vix_max": 19.0,
    "premium_min": 800.0,
    "premium_max": 1200.0,
    # strike = ATM (spot rounded to strike_step, x50 rounds up) + strike_offset
    "legs": (
        {"leg": 1, "side": "BUY", "option_type": "PE", "strike_offset": 100, "expiry": "NEXT_MONTH", "lots": 4},
        {"leg": 2, "side": "BUY", "option_type": "CE", "strike_offset": 100, "expiry": "NEXT_MONTH", "lots": 1},
        {"leg": 3, "side": "SELL", "option_type": "PE", "strike_offset": 0, "expiry": "NEXT_WEEKLY", "lots": 1},
        {"leg": 4, "side": "SELL", "option_type": "PE", "strike_offset": 300, "expiry": "NEXT_WEEKLY", "lots": 1},
        {"leg": 5, "side": "SELL", "option_type": "PE", "strike_offset": -300, "expiry": "NEXT_WEEKLY", "lots": 1},
    ),
    # Premium = per-unit LTP of these legs added together (option points, not rupees per lot).
    "premium_legs": (1, 2),
    "session_open": (9, 15),
    "session_close": (15, 30),
    # From this day of the month, the buy legs may use the late-month expiry.
    "late_month_from_day": 20,
    # Sell legs use the listed expiry this many steps after the nearest upcoming one.
    # 1 = the second listed expiry after today (about 15 days out).
    "weekly_expiry_skip": 1,
    # Auto square-off: marked P&L above this rupee amount, or 15:15 on the
    # last trading day before the sell-leg weekly expiry.
    "exit_pnl": 10000.0,
    "square_off": (15, 15),
    "paper_entry": (10, 10),
    "paper_entry_retry_until": (10, 20),
    "premium_mid": 1000.0,
}

MONTH_CHOICE_NEXT = "NEXT_MONTH"
MONTH_CHOICE_LATE = "LATE_MONTH"

PREMIUM_UNIT_NOTE = "Premium is in option points per unit (PE LTP + CE LTP), not rupees per lot."

_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
_HOLIDAY_LOCK = threading.Lock()
_HOLIDAY_CACHE: Dict[int, Tuple[date, frozenset]] = {}
_VIX_LOCK = threading.Lock()
_VIX_CACHE: Dict[str, Any] = {"day": None, "closes": [], "tried_at": 0.0, "through": None}
_VIX_RETRY_SECONDS = 300.0
_VIX_LTP_CLOSE: Dict[date, float] = {}


# ---------------------------------------------------------------- formatting

def fmt_day(d: Optional[date]) -> str:
    """25-Jan-27."""
    if d is None:
        return "—"
    return f"{d.day:02d}-{_MONTHS[d.month - 1]}-{d.year % 100:02d}"


def fmt_num(value: Optional[float]) -> str:
    """1,284 / 15.83 / 12 (at most two decimals, no trailing zeros)."""
    if value is None:
        return "—"
    text = f"{float(value):,.2f}".rstrip("0").rstrip(".")
    return text


def _range_text(lo: float, hi: float) -> str:
    return f"{fmt_num(lo)}–{fmt_num(hi)}"


# ---------------------------------------------------------- trading calendar

def nse_holidays(year: int) -> frozenset:
    """NSE holidays for ``year`` (Upstox list + known fallback), cached once per IST day."""
    today = mlo.ist_today()
    with _HOLIDAY_LOCK:
        hit = _HOLIDAY_CACHE.get(year)
        if hit and hit[0] == today:
            return hit[1]
    days: set = set()
    try:
        raw = mlo._upstox().get_market_holidays(year)
    except Exception:
        logger.info("safe calendar holiday fetch failed for %s", year, exc_info=True)
        raw = []
    from backend.services.upstox_service import NSE_KNOWN_HOLIDAYS

    for item in list(raw or []) + list(NSE_KNOWN_HOLIDAYS.get(year) or []):
        parsed = mlo._parse_date(item)
        if parsed is not None:
            days.add(parsed)
    out = frozenset(days)
    with _HOLIDAY_LOCK:
        _HOLIDAY_CACHE[year] = (today, out)
    return out


def is_trading_day(d: date) -> bool:
    return d.weekday() < 5 and d not in nse_holidays(d.year)


def previous_trading_day(d: date) -> date:
    cursor = d - timedelta(days=1)
    for _ in range(15):
        if is_trading_day(cursor):
            return cursor
        cursor -= timedelta(days=1)
    return cursor


def session_open(now: datetime, cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG) -> bool:
    """NSE cash session on a trading day, 09:15-15:30 IST."""
    clock = mlo.ist_now(now)
    if not is_trading_day(clock.date()):
        return False
    start = dtime(*cfg["session_open"])
    end = dtime(*cfg["session_close"])
    return start <= clock.time().replace(tzinfo=None) <= end


def _session_started(now: datetime, cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG) -> bool:
    clock = mlo.ist_now(now)
    return is_trading_day(clock.date()) and clock.time().replace(tzinfo=None) >= dtime(*cfg["session_open"])


# ------------------------------------------------------- strikes and expiries

def atm_strike(spot: float, step: int = 100) -> int:
    """Spot rounded to the nearest ``step``. Exactly halfway (x50) rounds up."""
    units = (Decimal(str(spot)) / Decimal(step)).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return int(units) * int(step)


def listed_expiries(instrument: str = "NIFTY") -> Tuple[List[date], List[date]]:
    """(every listed option expiry, monthly expiries) from the instrument master."""
    from backend.services.stock_option_signals import expiry_date_from_instrument

    every: set = set()
    monthly: set = set()
    for row in mlo._rows_for_instrument(instrument):
        exp = expiry_date_from_instrument(row)
        if exp is None:
            continue
        every.add(exp)
        if not row.get("weekly"):
            monthly.add(exp)
    return sorted(every), sorted(monthly)


def upcoming_listed_expiries(listed: Sequence[date], today: date) -> List[date]:
    return sorted(d for d in listed if d > today)


def next_weekly_expiry(
    listed: Sequence[date],
    today: date,
    skip: Optional[int] = None,
) -> Optional[date]:
    """Listed expiry ``skip`` steps after the nearest upcoming one.

    skip 0 is the nearest upcoming expiry. skip 1 is the one after that.
    Dates come from the instrument master, so holiday shifts are already applied.
    """
    steps = int(SAFE_CALENDAR_CONFIG["weekly_expiry_skip"] if skip is None else skip)
    upcoming = upcoming_listed_expiries(listed, today)
    if steps < 0 or len(upcoming) <= steps:
        return None
    return upcoming[steps]


def next_month_expiry(monthly: Sequence[date], today: date) -> Optional[date]:
    upcoming = sorted(d for d in monthly if d >= today)
    return upcoming[1] if len(upcoming) >= 2 else None


def late_month_expiry(monthly: Sequence[date], today: date) -> Optional[date]:
    """Monthly after the normal next-month expiry. 23 Dec 2026 → 23 Feb 2027."""
    normal = next_month_expiry(monthly, today)
    if normal is None:
        return None
    after = sorted(d for d in monthly if d > normal)
    return after[0] if after else None


def late_month_available(today: date, cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG) -> bool:
    return today.day >= int(cfg["late_month_from_day"])


def resolve_month_choice(
    choice: Optional[str],
    today: date,
    cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG,
) -> str:
    """Late month is the default from the configured day. Before that day, always next month."""
    if not late_month_available(today, cfg):
        return MONTH_CHOICE_NEXT
    token = str(choice or "").strip().upper().replace("-", "_").replace(" ", "_")
    if token in ("", "LATE", "LATE_MONTH", "LATEMONTH"):
        return MONTH_CHOICE_LATE
    if token in ("NEXT", "NEXT_MONTH", "NEXTMONTH", "NORMAL"):
        return MONTH_CHOICE_NEXT
    return MONTH_CHOICE_LATE


def month_expiry_for(choice: str, monthly: Sequence[date], today: date) -> Optional[date]:
    if choice == MONTH_CHOICE_LATE:
        return late_month_expiry(monthly, today)
    return next_month_expiry(monthly, today)


def plan_legs(
    spot: float,
    today: date,
    listed: Sequence[date],
    monthly: Sequence[date],
    cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG,
    month_expiry: Optional[date] = None,
) -> Tuple[int, List[Dict[str, Any]], List[str]]:
    """(ATM, legs, problems). Legs carry side, right, strike, expiry, and lots."""
    atm = atm_strike(spot, int(cfg["strike_step"]))
    skip = int(cfg["weekly_expiry_skip"])
    weekly = next_weekly_expiry(listed, today, skip)
    month = month_expiry if month_expiry is not None else next_month_expiry(monthly, today)
    problems: List[str] = []
    if month is None:
        problems.append("No next-month NIFTY monthly expiry is listed in the instrument master.")
    if weekly is None:
        upcoming = upcoming_listed_expiries(listed, today)
        need = skip + 1
        problems.append(
            f"Need {need} listed NIFTY expiries after today for the weekly sell legs "
            f"(skip {skip}); only {len(upcoming)} listed."
        )
    legs = []
    for spec in cfg["legs"]:
        expiry = month if spec["expiry"] == "NEXT_MONTH" else weekly
        legs.append({
            "leg": spec["leg"],
            "side": spec["side"],
            "option_type": spec["option_type"],
            "strike": atm + int(spec["strike_offset"]),
            "expiry": expiry,
            "expiry_kind": spec["expiry"],
            "lots": int(spec["lots"]),
        })
    return atm, legs, problems


# --------------------------------------------------------------------- gates

def vix_gate(vix: Optional[float], cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG) -> Dict[str, Any]:
    lo, hi = float(cfg["vix_min"]), float(cfg["vix_max"])
    allowed = f"(allowed {_range_text(lo, hi)})"
    out = {"value": vix, "min": lo, "max": hi, "ok": False}
    if vix is None:
        out["message"] = "India VIX unavailable (no quote from Upstox; the login token may have expired)."
    elif vix < lo:
        out["message"] = f"India VIX {fmt_num(vix)} is below {fmt_num(lo)} {allowed}."
    elif vix > hi:
        out["message"] = f"India VIX {fmt_num(vix)} is above {fmt_num(hi)} {allowed}."
    else:
        out["ok"] = True
        out["message"] = f"India VIX {fmt_num(vix)} is within {_range_text(lo, hi)}."
    return out


def premium_gate(
    pe_leg: Dict[str, Any],
    ce_leg: Dict[str, Any],
    cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG,
) -> Dict[str, Any]:
    lo, hi = float(cfg["premium_min"]), float(cfg["premium_max"])
    pe_ltp = mlo._as_float(pe_leg.get("ltp"))
    ce_ltp = mlo._as_float(ce_leg.get("ltp"))
    label = f"{pe_leg['option_type']} {pe_leg['strike']} + {ce_leg['option_type']} {ce_leg['strike']}"
    if pe_leg.get("expiry") == ce_leg.get("expiry"):
        label += f" ({fmt_day(pe_leg.get('expiry'))})"
    out = {
        "value": None,
        "pe_ltp": pe_ltp,
        "ce_ltp": ce_ltp,
        "min": lo,
        "max": hi,
        "ok": False,
        "unit_note": PREMIUM_UNIT_NOTE,
    }
    missing = [
        f"{leg['option_type']} {leg['strike']} ({fmt_day(leg.get('expiry'))})"
        for leg, px in ((pe_leg, pe_ltp), (ce_leg, ce_ltp))
        if px is None
    ]
    if missing:
        out["message"] = "Premium unavailable: no LTP for " + " and ".join(missing) + "."
        return out
    total = round(pe_ltp + ce_ltp, 2)
    out["value"] = total
    allowed = f"(allowed {_range_text(lo, hi)})"
    if total < lo:
        out["message"] = f"Premium {label} = {fmt_num(total)} is below {fmt_num(lo)} {allowed}."
    elif total > hi:
        out["message"] = f"Premium {label} = {fmt_num(total)} is above {fmt_num(hi)} {allowed}."
    else:
        out["ok"] = True
        out["message"] = f"Premium {label} = {fmt_num(total)} is within {_range_text(lo, hi)}."
    return out


# ---------------------------------------------------------------- VIX series

def _vix_daily_closes(today: date) -> List[Tuple[date, float]]:
    ux = mlo._upstox()
    candles = ux.get_historical_candles_by_instrument_key(INDIA_VIX_KEY, interval="days/1", days_back=12) or []
    out: Dict[date, float] = {}
    for candle in candles:
        stamp = str((candle or {}).get("timestamp") or "")[:10]
        day = mlo._parse_date(stamp)
        close = mlo._as_float((candle or {}).get("close"))
        if day is None or close is None or close <= 0 or day >= today:
            continue
        out[day] = close
    return sorted(out.items())


def vix_closes_before(today: date, fetch: Optional[Callable[[date], List[Tuple[date, float]]]] = None) -> List[Tuple[date, float]]:
    """India VIX daily closes strictly before ``today``. One fetch per IST day (retry after 5 min on failure)."""
    with _VIX_LOCK:
        if _VIX_CACHE["day"] == today and _VIX_CACHE["closes"]:
            return list(_VIX_CACHE["closes"])
        if _VIX_CACHE["day"] == today and time.monotonic() - float(_VIX_CACHE["tried_at"]) < _VIX_RETRY_SECONDS:
            return list(_VIX_CACHE["closes"])
    try:
        closes = (fetch or _vix_daily_closes)(today)
    except Exception:
        logger.info("safe calendar VIX history fetch failed", exc_info=True)
        closes = []
    with _VIX_LOCK:
        _VIX_CACHE.update({"day": today, "closes": list(closes), "tried_at": time.monotonic()})
    return list(closes)


def last_completed_trading_day(now: datetime) -> date:
    """Last NSE session whose close should already be known."""
    clock = mlo.ist_now(now)
    today = clock.date()
    if is_trading_day(today) and clock.time().replace(tzinfo=None) >= dtime(*SAFE_CALENDAR_CONFIG["session_close"]):
        return today
    return previous_trading_day(today)


def _candle_day(stamp: Any) -> Optional[date]:
    text = str(stamp or "")
    # Upstox index candles are stamped in IST, e.g. 2026-12-23T15:00:00+05:30.
    return mlo._parse_date(text[:10])


def _vix_intraday_close(day: date) -> Optional[float]:
    """Last intraday India VIX print on ``day``, when the daily candle is not published yet."""
    ux = mlo._upstox()
    rows = ux.get_historical_candles_by_instrument_key(INDIA_VIX_KEY, interval="minutes/30", days_back=5) or []
    last_stamp = ""
    last_close = None
    for candle in rows:
        if _candle_day((candle or {}).get("timestamp")) != day:
            continue
        close = mlo._as_float((candle or {}).get("close"))
        stamp = str((candle or {}).get("timestamp") or "")
        if close is None or close <= 0:
            continue
        if stamp >= last_stamp:
            last_stamp = stamp
            last_close = close
    return last_close


def completed_vix_closes(
    now: datetime,
    live: Optional[float] = None,
    *,
    daily: Optional[Sequence[Tuple[date, float]]] = None,
    intraday_close: Optional[Callable[[date], Optional[float]]] = None,
) -> List[Tuple[date, float]]:
    """Daily closes through the last completed session. Never drops that day silently.

    Upstox often publishes the daily India VIX candle hours after the close.
    If that candle is missing, use the session's last intraday print, or the
    last India VIX LTP while the next session has not opened.
    """
    clock = mlo.ist_now(now)
    through = last_completed_trading_day(clock)
    if daily is None:
        # Historical fetch is keyed by calendar day and excludes ``today``.
        # Ask for closes before the day after ``through`` so that session is included
        # once its daily candle exists.
        daily = vix_closes_before(through + timedelta(days=1))
    by_day = {day: close for day, close in daily if day <= through}
    if through not in by_day:
        filled = None
        try:
            filled = (intraday_close or _vix_intraday_close)(through)
        except Exception:
            logger.info("safe calendar VIX intraday close fetch failed", exc_info=True)
            filled = None
        if filled is None and live is not None and not session_open(clock):
            filled = float(live)
        if filled is None:
            filled = _VIX_LTP_CLOSE.get(through)
        if filled is not None and filled > 0:
            by_day[through] = float(filled)
            if not session_open(clock):
                _VIX_LTP_CLOSE[through] = float(filled)
    elif not session_open(clock) and live is not None and through == clock.date():
        _VIX_LTP_CLOSE[through] = float(by_day[through])
    return sorted(by_day.items())


def vix_series(
    live: Optional[float],
    closes: Sequence[Tuple[date, float]],
    *,
    session_started: bool,
    entry_date: Optional[date] = None,
    today: Optional[date] = None,
) -> Dict[str, Any]:
    """VIX chain from the trade entry day, oldest first, at most three points.

    Days before ``entry_date`` are omitted. A trade entered today shows only
    today's value; a one-day-old trade shows two values. Once three sessions
    since entry exist, the latest three are shown.
    """
    closes = sorted(closes)
    if entry_date is not None:
        closes = [(day, close) for day, close in closes if day >= entry_date]
    if today is not None:
        closes = [(day, close) for day, close in closes if day <= today]
    points: List[Dict[str, Any]] = []
    live_ok = live is not None and (entry_date is None or today is None or today >= entry_date)
    if session_started:
        if today is not None:
            closes = [(day, close) for day, close in closes if day < today]
        keep = 2 if live_ok else 3
        for day, close in closes[-keep:]:
            points.append({"date": day.isoformat(), "value": close, "kind": "close"})
        if live_ok:
            points.append({
                "date": today.isoformat() if today is not None else None,
                "value": float(live),
                "kind": "live",
            })
    else:
        for day, close in closes[-3:]:
            points.append({"date": day.isoformat(), "value": close, "kind": "close"})
    points = points[-3:]
    values = [p["value"] for p in points]
    text = "VIX " + " → ".join(fmt_num(v) for v in values) if values else "VIX —"
    if values:
        text += " (today)" if points[-1]["kind"] == "live" else f" (last close {fmt_day(mlo._parse_date(points[-1]['date']))})"
    declining = None
    if session_started and len(points) == 3 and points[-1]["kind"] == "live":
        declining = values[0] > values[1] > values[2]
    return {
        "points": points,
        "text": text,
        "live": float(live) if live is not None else None,
        "declining": declining,
    }


# ------------------------------------------------------------- trade display

def trade_expiries(legs: Sequence[Dict[str, Any]], today: Optional[date] = None) -> Dict[str, Any]:
    """Next-month (Buy legs) and weekly (Sell legs) expiries for one Safe Calendar."""
    day = today or mlo.ist_today()

    def expiries(side: str, open_only: bool) -> List[date]:
        out = []
        for leg in legs or []:
            if str(leg.get("side") or "").upper() != side:
                continue
            if open_only and mlo.leg_is_exited(leg):
                continue
            exp = mlo._parse_date(leg.get("leg_expiry_date"))
            if exp is not None:
                out.append(exp)
        return out

    sells_open = expiries("SELL", True)
    upcoming = [d for d in sells_open if d >= day]
    weekly = min(upcoming) if upcoming else (max(sells_open) if sells_open else None)
    if weekly is None:
        every_sell = expiries("SELL", False)
        weekly = max(every_sell) if every_sell else None
    buys = expiries("BUY", True) or expiries("BUY", False)
    month = max(buys) if buys else None
    return {
        "next_month_expiry": month.isoformat() if month else None,
        "weekly_expiry": weekly.isoformat() if weekly else None,
        "expiry_text": f"{fmt_day(month)} / {fmt_day(weekly)}",
    }


def exit_alerts(
    trade: Dict[str, Any],
    series: Dict[str, Any],
    now: datetime,
) -> List[Dict[str, Any]]:
    """Exit-this-trade conditions. Only on trading days inside 09:15-15:30 IST."""
    if str(trade.get("status") or "ACTIVE").strip().upper() != "ACTIVE":
        return []
    clock = mlo.ist_now(now)
    if not session_open(clock):
        return []
    today = clock.date()
    paper = "PAPER " if mlo.is_paper_trade(trade) else ""
    name = f"Exit {paper}Safe Calendar-NIFTY #{trade.get('trade_no') if trade.get('trade_no') is not None else '?'}"
    out: List[Dict[str, Any]] = []
    tid = str(trade.get("id") or "")
    if series.get("declining"):
        values = " → ".join(fmt_num(p["value"]) for p in series.get("points") or [])
        out.append({
            "code": "VIX_DECLINING",
            "key": f"{tid}:VIX_DECLINING:{today.isoformat()}",
            "message": (
                f"{name}: India VIX declining 3 days ({values}). "
                "Each of the last two closes and today's live VIX is lower than the one before."
            ),
        })
    weekly = mlo._parse_date((trade.get("safe_calendar") or {}).get("weekly_expiry"))
    if weekly is not None and weekly > today and previous_trading_day(weekly) == today:
        out.append({
            "code": "DAY_BEFORE_WEEKLY",
            "key": f"{tid}:DAY_BEFORE_WEEKLY:{today.isoformat()}",
            "message": (
                f"{name}: last trading day before the weekly expiry {fmt_day(weekly)} of the sell legs."
            ),
        })
    return out


def annotate(trades: Sequence[Dict[str, Any]], vix_live: Optional[float], now: datetime) -> None:
    """Attach the VIX series and exit alerts to Safe Calendar trades (others are untouched)."""
    safe = [t for t in trades or [] if mlo.is_safe_calendar(t)]
    if not safe:
        return
    clock = mlo.ist_now(now)
    today = clock.date()
    opened = session_open(clock)
    closes = completed_vix_closes(clock, vix_live)
    if opened:
        closes = [(day, close) for day, close in closes if day < today]
    for trade in safe:
        view = trade.setdefault("safe_calendar", {})
        if not view.get("expiry_text"):
            view.update(trade_expiries(trade.get("legs") or [], today))
        entry = mlo._parse_date(trade.get("entry_date"))
        series = vix_series(
            vix_live,
            closes,
            session_started=opened,
            entry_date=entry,
            today=today,
        )
        view["vix"] = series
        alerts = exit_alerts(trade, series, clock)
        view["exit_alerts"] = alerts
        trade["safe_exit_alert"] = bool(alerts)
        trade["safe_exit_message"] = " ".join(a["message"] for a in alerts)


# ------------------------------------------------------------ preview/create

def _quote_spot_and_vix() -> Tuple[Optional[float], Optional[float]]:
    quotes = mlo._fetch_ltps([NIFTY_SPOT_KEY, INDIA_VIX_KEY])
    return quotes.get(NIFTY_SPOT_KEY), quotes.get(INDIA_VIX_KEY)


def _signature(legs: Sequence[Dict[str, Any]]) -> str:
    return "|".join(
        f"{leg['side']}:{leg['option_type']}:{leg['strike']}:{leg['expiry'].isoformat() if leg.get('expiry') else '-'}:{leg['lots']}"
        for leg in legs
    )


def _public_legs(legs: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    return [
        {
            **{k: v for k, v in leg.items() if k != "expiry"},
            "expiry": leg["expiry"].isoformat() if leg.get("expiry") else None,
            "expiry_label": fmt_day(leg.get("expiry")),
        }
        for leg in legs
    ]


def _resolve_and_price(
    instrument: str,
    legs: List[Dict[str, Any]],
    cfg: Dict[str, Any],
    ltps: Optional[Dict[str, Optional[float]]] = None,
) -> Tuple[List[str], Optional[Dict[str, Any]], List[str]]:
    """Attach contract keys, fetch LTPs when not supplied, and score the premium gate."""
    data_problems: List[str] = []
    for leg in legs:
        if leg["expiry"] is None:
            continue
        try:
            contract = mlo.resolve_option_contract(instrument, leg["strike"], leg["option_type"], leg["expiry"])
        except mlo.MultiLegValidationError as exc:
            data_problems.append(
                f"Contract not found for {leg['option_type']} {leg['strike']} {fmt_day(leg['expiry'])}: {exc}"
            )
            continue
        leg["instrument_key"] = contract["instrument_key"]
        leg["contract_lot_size"] = int(contract["lot_size"])
        leg["qty"] = leg["lots"] * int(contract["lot_size"])
        listed_exp = contract.get("expiry")
        if isinstance(listed_exp, date) and not isinstance(listed_exp, datetime):
            leg["expiry"] = listed_exp
    keys = [leg["instrument_key"] for leg in legs if leg.get("instrument_key")]
    if ltps is None:
        try:
            ltps = mlo._fetch_ltps(keys) if keys else {}
        except Exception as exc:
            logger.info("safe calendar leg quotes failed: %s", exc)
            ltps = {}
    for leg in legs:
        leg["ltp"] = ltps.get(leg.get("instrument_key")) if leg.get("instrument_key") else None
        if leg.get("instrument_key") and leg["ltp"] is None:
            data_problems.append(
                f"No LTP for {leg['side']} {leg['option_type']} {leg['strike']} ({fmt_day(leg['expiry'])})."
            )
    premium = None
    by_no = {leg["leg"]: leg for leg in legs}
    first, second = (by_no.get(n) for n in cfg["premium_legs"])
    if first and second:
        premium = premium_gate(first, second, cfg)
    return keys, premium, data_problems


def _choice_summary(
    choice: str,
    label: str,
    legs: Sequence[Dict[str, Any]],
    premium: Optional[Dict[str, Any]],
    vix_ok: bool,
    data_problems: Sequence[str],
    recommended: bool,
) -> Dict[str, Any]:
    months = [leg["expiry"] for leg in legs if leg.get("expiry_kind") == "NEXT_MONTH" and leg.get("expiry")]
    weeks = [leg["expiry"] for leg in legs if leg.get("expiry_kind") == "NEXT_WEEKLY" and leg.get("expiry")]
    problems: List[str] = []
    if not vix_ok:
        problems.append("VIX check failed")
    if premium is not None and not premium.get("ok") and premium.get("value") is not None:
        problems.append(premium["message"])
    problems.extend(data_problems)
    month = months[0] if months else None
    week = weeks[0] if weeks else None
    return {
        "choice": choice,
        "label": label,
        "recommended": recommended,
        "expiry": month.isoformat() if isinstance(month, date) else None,
        "expiry_label": fmt_day(month if isinstance(month, date) else None),
        "weekly_expiry": week.isoformat() if isinstance(week, date) else None,
        "weekly_label": fmt_day(week if isinstance(week, date) else None),
        "premium": premium,
        "legs": _public_legs(legs),
        "can_create": not problems and bool(legs),
        "signature": _signature(legs) if legs else "",
    }


def compute_plan(
    now: Optional[datetime] = None,
    cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG,
    month_choice: Optional[str] = None,
) -> Dict[str, Any]:
    """Dry run: legs, prices, VIX and premium checks. Nothing is written.

    From ``late_month_from_day`` the buy-leg expiry defaults to late month.
    ``month_choice`` NEXT_MONTH or LATE_MONTH selects which one is scored.
    """
    clock = mlo.ist_now(now)
    today = clock.date()
    instrument = cfg["instrument"]
    market_open = session_open(clock, cfg)
    data_problems: List[str] = []
    try:
        spot, vix = _quote_spot_and_vix()
    except Exception as exc:
        logger.info("safe calendar spot/VIX quote failed: %s", exc)
        spot, vix = None, None
    late_ok = late_month_available(today, cfg)
    choice = resolve_month_choice(month_choice, today, cfg)
    plan: Dict[str, Any] = {
        "ok": True,
        "can_create": False,
        "instrument": instrument,
        "as_of": clock.isoformat(),
        "market_open": market_open,
        "spot": spot,
        "atm": None,
        "next_month_expiry": None,
        "weekly_expiry": None,
        "month_choice": choice,
        "late_month_available": False,
        "recommended_month_choice": MONTH_CHOICE_LATE if late_ok else MONTH_CHOICE_NEXT,
        "late_month_from_day": int(cfg["late_month_from_day"]),
        "normal_next_month_expiry": None,
        "late_month_expiry": None,
        "expiry_options": [],
        "legs": [],
        "vix": vix_gate(vix, cfg),
        "premium": None,
        "config": {
            "vix_min": cfg["vix_min"],
            "vix_max": cfg["vix_max"],
            "premium_min": cfg["premium_min"],
            "premium_max": cfg["premium_max"],
            "premium_unit_note": PREMIUM_UNIT_NOTE,
            "late_month_from_day": int(cfg["late_month_from_day"]),
        },
        "signature": "",
    }
    legs: List[Dict[str, Any]] = []
    if spot is None:
        data_problems.append("NIFTY spot unavailable (no quote from Upstox; the login token may have expired).")
    else:
        listed, monthly = listed_expiries(instrument)
        if not listed:
            data_problems.append("NIFTY option contracts are not loaded from the instrument master.")
        normal = next_month_expiry(monthly, today)
        late = late_month_expiry(monthly, today) if late_ok else None
        plan["normal_next_month_expiry"] = normal.isoformat() if normal else None
        plan["late_month_expiry"] = late.isoformat() if late else None
        plan["late_month_available"] = bool(late_ok and late is not None and normal is not None and late != normal)
        if choice == MONTH_CHOICE_LATE and not plan["late_month_available"]:
            choice = MONTH_CHOICE_NEXT
            plan["month_choice"] = choice
        selected_month = late if choice == MONTH_CHOICE_LATE else normal
        atm, legs, expiry_problems = plan_legs(
            spot, today, listed, monthly, cfg, month_expiry=selected_month
        )
        plan["atm"] = atm
        if listed:
            data_problems.extend(expiry_problems)

        alt_legs: List[Dict[str, Any]] = []
        if plan["late_month_available"]:
            other = normal if choice == MONTH_CHOICE_LATE else late
            _, alt_legs, _ = plan_legs(spot, today, listed, monthly, cfg, month_expiry=other)
            # Resolve both books before one quote batch.
            for book in (legs, alt_legs):
                for leg in book:
                    if leg["expiry"] is None or leg.get("instrument_key"):
                        continue
                    try:
                        contract = mlo.resolve_option_contract(
                            instrument, leg["strike"], leg["option_type"], leg["expiry"]
                        )
                    except mlo.MultiLegValidationError:
                        continue
                    leg["instrument_key"] = contract["instrument_key"]
                    leg["contract_lot_size"] = int(contract["lot_size"])
                    leg["qty"] = leg["lots"] * int(contract["lot_size"])
                    listed_exp = contract.get("expiry")
                    if isinstance(listed_exp, date) and not isinstance(listed_exp, datetime):
                        leg["expiry"] = listed_exp
            keys = list(dict.fromkeys(
                [leg["instrument_key"] for leg in legs + alt_legs if leg.get("instrument_key")]
            ))
            try:
                ltps = mlo._fetch_ltps(keys) if keys else {}
            except Exception as exc:
                logger.info("safe calendar leg quotes failed: %s", exc)
                ltps = {}
            _, plan["premium"], priced_problems = _resolve_and_price(instrument, legs, cfg, ltps)
            data_problems.extend(priced_problems)
            _, alt_premium, alt_problems = _resolve_and_price(instrument, alt_legs, cfg, ltps)
        else:
            _, plan["premium"], priced_problems = _resolve_and_price(instrument, legs, cfg)
            data_problems.extend(priced_problems)
            alt_premium = None
            alt_problems = []

        months = [leg["expiry"] for leg in legs if leg["expiry_kind"] == "NEXT_MONTH" and leg["expiry"]]
        weeks = [leg["expiry"] for leg in legs if leg["expiry_kind"] == "NEXT_WEEKLY" and leg["expiry"]]
        plan["next_month_expiry"] = months[0].isoformat() if months else None
        plan["weekly_expiry"] = weeks[0].isoformat() if weeks else None

        if plan["late_month_available"]:
            selected_label = "Late month" if choice == MONTH_CHOICE_LATE else "Next month"
            other_choice = MONTH_CHOICE_NEXT if choice == MONTH_CHOICE_LATE else MONTH_CHOICE_LATE
            other_label = "Next month" if other_choice == MONTH_CHOICE_NEXT else "Late month"
            options = [
                _choice_summary(
                    choice, selected_label, legs, plan["premium"], plan["vix"]["ok"],
                    priced_problems, choice == plan["recommended_month_choice"],
                ),
                _choice_summary(
                    other_choice, other_label, alt_legs, alt_premium, plan["vix"]["ok"],
                    alt_problems, other_choice == plan["recommended_month_choice"],
                ),
            ]
            options.sort(key=lambda row: 0 if row["choice"] == MONTH_CHOICE_NEXT else 1)
            plan["expiry_options"] = options

    gate_problems = []
    if not plan["vix"]["ok"]:
        gate_problems.append(plan["vix"]["message"])
    if plan["premium"] is not None and not plan["premium"]["ok"]:
        if plan["premium"]["value"] is not None:
            gate_problems.append(plan["premium"]["message"])
    problems = gate_problems + list(dict.fromkeys(data_problems))
    plan["problems"] = problems
    plan["can_create"] = not problems
    plan["signature"] = _signature(legs) if legs else ""
    plan["legs"] = _public_legs(legs)
    plan["message"] = (
        "All checks passed. Confirm to record the trade (journal only, no broker order)."
        if plan["can_create"]
        else "Can't create: " + " ".join(problems)
    )
    return plan


def create_safe_calendar(
    expected_signature: Optional[str] = None,
    now: Optional[datetime] = None,
    cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG,
    month_choice: Optional[str] = None,
) -> Dict[str, Any]:
    """Re-run the plan with fresh LTPs for the chosen expiry and record only when every check passes.

    Paper Safe Calendar trades can be created at any time. Entry price is each
    leg's last traded price. Exit alerts still fire only in market hours.
    """
    clock = mlo.ist_now(now)
    plan = compute_plan(clock, cfg, month_choice=month_choice)
    if not plan["can_create"]:
        return {
            "ok": False,
            "created": False,
            "message": "Not created: " + " ".join(plan["problems"]),
            "preview": plan,
        }
    if expected_signature and expected_signature != plan["signature"]:
        return {
            "ok": False,
            "created": False,
            "message": (
                f"Not created: the legs changed since the preview (NIFTY is now {fmt_num(plan['spot'])}). "
                "Review the new legs and confirm again."
            ),
            "preview": plan,
        }
    stamp = clock.isoformat()
    body = {
        "trade_type": "CALENDAR",
        "instrument": plan["instrument"],
        "spot_price_entry": plan["spot"],
        "entry_date": clock.date().isoformat(),
        "expiry_date": plan["weekly_expiry"],
        "strategy_tag": SAFE_CALENDAR_TAG,
        "is_paper": True,
        "legs": [
            {
                "qualifier": "MAIN",
                "side": leg["side"],
                "option_type": leg["option_type"],
                "strike_price": leg["strike"],
                "leg_expiry_date": leg["expiry"],
                "entry_price": leg["ltp"],
                "entry_time": stamp,
                "ltp": leg["ltp"],
                "lot_size": leg["qty"],
            }
            for leg in plan["legs"]
        ],
    }
    trade = mlo.create_trade(body)
    no = trade.get("trade_no")
    return {
        "ok": True,
        "created": True,
        "message": (
            f"Created PAPER Safe Calendar-NIFTY #{no if no is not None else ''} "
            "for forward testing (journal only, no broker order)."
        ),
        "trade": trade,
        "preview": plan,
    }


# ------------------------------------------------------ auto exit / scheduler

_EXIT_LOCK = threading.Lock()
_ENTRY_LOCK = threading.Lock()
_ENTRY_DECIDED: Dict[str, Any] = {"day": None}


def weekly_exit_day(trade: Dict[str, Any]) -> Optional[date]:
    """Last trading day before the sell-leg weekly expiry stored on the trade."""
    weekly = mlo._parse_date((trade.get("safe_calendar") or {}).get("weekly_expiry"))
    if weekly is None:
        view = trade_expiries(trade.get("legs") or [])
        weekly = mlo._parse_date(view.get("weekly_expiry"))
    if weekly is None:
        return None
    return previous_trading_day(weekly)


def weekly_square_off_due(trade: Dict[str, Any], now: datetime) -> bool:
    """True at or after 15:15 IST on the day before weekly expiry, and after that day."""
    if str(trade.get("status") or "ACTIVE").strip().upper() != "ACTIVE":
        return False
    clock = mlo.ist_now(now)
    exit_day = weekly_exit_day(trade)
    if exit_day is None:
        return False
    today = clock.date()
    if today > exit_day:
        return True
    if today < exit_day:
        return False
    hour, minute = SAFE_CALENDAR_CONFIG["square_off"]
    return clock.time().replace(tzinfo=None) >= dtime(int(hour), int(minute))


def pnl_square_off_due(pnl: Optional[float], cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG) -> bool:
    """True when marked trade P&L is more than the configured rupee threshold."""
    if pnl is None:
        return False
    return float(pnl) > float(cfg["exit_pnl"])


def _leg_quote_key(trade: Dict[str, Any], leg: Dict[str, Any]) -> Optional[str]:
    return mlo.quote_instrument_key(
        trade.get("instrument"),
        leg.get("strike_price"),
        leg.get("option_type"),
        leg.get("leg_expiry_date"),
        leg.get("instrument_key"),
    )


def fetch_open_leg_ltps(trade: Dict[str, Any]) -> Dict[str, Optional[float]]:
    keys: List[str] = []
    for leg in trade.get("legs") or []:
        if mlo.leg_is_exited(leg):
            continue
        key = _leg_quote_key(trade, leg)
        if key and key not in keys:
            keys.append(key)
    if not keys:
        return {}
    try:
        return mlo._fetch_ltps(keys)
    except Exception as exc:
        logger.info("safe calendar exit quotes failed: %s", exc)
        return {k: None for k in keys}


def marked_trade_pnl(
    trade: Dict[str, Any],
    ltps: Optional[Dict[str, Optional[float]]] = None,
) -> Optional[float]:
    """Marked P&L using broker LTPs on every still-open leg. None if any LTP is missing."""
    quotes = ltps if ltps is not None else fetch_open_leg_ltps(trade)
    pnls: List[Optional[float]] = []
    for leg in trade.get("legs") or []:
        if mlo.leg_is_exited(leg):
            pnls.append(mlo.leg_pnl_from_row(leg, instrument=trade.get("instrument")))
            continue
        key = _leg_quote_key(trade, leg)
        px = quotes.get(key) if key else None
        if px is None:
            return None
        marked = dict(leg)
        marked["ltp"] = px
        pnls.append(mlo.leg_pnl_from_row(marked, instrument=trade.get("instrument")))
    return mlo.trade_pnl(pnls)


def _exit_leg_payload(
    trade: Dict[str, Any],
    ltps: Dict[str, Optional[float]],
    stamp: str,
) -> Tuple[Optional[List[Dict[str, Any]]], Optional[str]]:
    legs: List[Dict[str, Any]] = []
    for leg in trade.get("legs") or []:
        row = {
            "id": leg.get("id"),
            "qualifier": leg.get("qualifier") or "MAIN",
            "side": leg.get("side"),
            "option_type": leg.get("option_type"),
            "strike_price": leg.get("strike_price"),
            "leg_expiry_date": leg.get("leg_expiry_date"),
            "entry_price": leg.get("entry_price"),
            "entry_time": leg.get("entry_time"),
            "exit_price": leg.get("exit_price"),
            "exit_time": leg.get("exit_time"),
            "ltp": leg.get("ltp"),
            "lot_size": leg.get("lot_size"),
            "instrument_key": leg.get("instrument_key"),
        }
        if mlo.leg_is_exited(leg):
            legs.append(row)
            continue
        key = _leg_quote_key(trade, leg)
        px = ltps.get(key) if key else None
        if px is None:
            label = f"{leg.get('side')} {leg.get('option_type')} {leg.get('strike_price')}"
            return None, f"No LTP for {label}"
        row["exit_price"] = px
        row["exit_time"] = stamp
        row["ltp"] = px
        if key:
            row["instrument_key"] = key
        legs.append(row)
    if not legs:
        return None, "trade has no legs"
    return legs, None


def square_off_safe_calendar(
    trade_id: str,
    *,
    reason: str,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Fetch broker LTPs, write them as exit prices, and close the Safe Calendar trade."""
    clock = mlo.ist_now(now)
    stamp = clock.isoformat()
    with _EXIT_LOCK:
        current = mlo.get_trade(trade_id)
        if not current:
            return {"ok": False, "closed": False, "message": "trade not found"}
        if not mlo.is_safe_calendar(current):
            return {"ok": False, "closed": False, "message": "not a Safe Calendar trade"}
        if str(current.get("status") or "").strip().upper() != "ACTIVE":
            return {"ok": False, "closed": False, "message": "trade is already closed"}
        ltps = fetch_open_leg_ltps(current)
        legs, problem = _exit_leg_payload(current, ltps, stamp)
        if problem or legs is None:
            return {"ok": False, "closed": False, "message": problem or "exit prices unavailable"}
        closed = mlo.close_trade(trade_id, {"legs": legs})
        no = closed.get("trade_no")
        paper = "PAPER " if mlo.is_paper_trade(closed) else ""
        return {
            "ok": True,
            "closed": True,
            "reason": reason,
            "message": (
                f"Squared off {paper}Safe Calendar-NIFTY #{no if no is not None else ''} "
                f"({reason})."
            ),
            "trade": closed,
        }


def monitor_safe_calendar_exits(now: Optional[datetime] = None) -> Dict[str, Any]:
    """Square off active Safe Calendar trades on P&L > 10,000 or the 15:15 weekly exit."""
    clock = mlo.ist_now(now)
    closed: List[Dict[str, Any]] = []
    skipped: List[Dict[str, Any]] = []
    for trade in mlo.list_active():
        if not mlo.is_safe_calendar(trade):
            continue
        if str(trade.get("status") or "ACTIVE").strip().upper() != "ACTIVE":
            continue
        due_weekly = weekly_square_off_due(trade, clock)
        due_pnl = False
        pnl = None
        if session_open(clock) or due_weekly:
            ltps = fetch_open_leg_ltps(trade)
            pnl = marked_trade_pnl(trade, ltps)
            due_pnl = session_open(clock) and pnl_square_off_due(pnl)
        if not due_weekly and not due_pnl:
            continue
        reason = "P&L above 10,000" if due_pnl and not due_weekly else (
            "P&L above 10,000" if due_pnl else "3:15 PM before weekly expiry"
        )
        if due_pnl and due_weekly:
            reason = "P&L above 10,000 and 3:15 PM before weekly expiry"
        result = square_off_safe_calendar(str(trade.get("id")), reason=reason, now=clock)
        if result.get("closed"):
            closed.append(result)
            logger.info("safe calendar exit: %s", result.get("message"))
        else:
            skipped.append({"id": trade.get("id"), "reason": reason, "message": result.get("message")})
            logger.info("safe calendar exit skipped #%s: %s", trade.get("trade_no"), result.get("message"))
    return {"ok": True, "closed": len(closed), "skipped": len(skipped), "results": closed, "pending": skipped}


def list_safe_calendar_log() -> List[Dict[str, Any]]:
    """Closed Safe Calendar trades for the Calendar Log tab."""
    return mlo._query_trades(
        "t.status = 'CLOSED' AND UPPER(COALESCE(t.strategy_tag, '')) = :tag AND t.trade_type = 'CALENDAR'",
        {"tag": SAFE_CALENDAR_TAG},
    )


def paper_safe_calendar_created_on(day: date) -> bool:
    rows = mlo._query_trades(
        "UPPER(COALESCE(t.strategy_tag, '')) = :tag AND COALESCE(t.is_paper, FALSE) = TRUE "
        "AND t.entry_date = :entry_date",
        {"tag": SAFE_CALENDAR_TAG, "entry_date": day},
    )
    return bool(rows)


def _missing_market_data(plan: Dict[str, Any]) -> bool:
    text = " ".join(str(p) for p in (plan.get("problems") or [])).lower()
    tokens = ("unavailable", "no ltp", "not loaded", "no quote", "contract not found")
    return any(tok in text for tok in tokens)


def pick_scheduled_month_choice(
    now: Optional[datetime] = None,
    cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG,
) -> Dict[str, Any]:
    """Pick the far-month buy expiry whose CE+PE premium is in 800–1200.

    When both next month and late month pass, keep the premium closer to 1,000.
    A tie keeps the usual recommended month.
    """
    clock = mlo.ist_now(now)
    today = clock.date()
    choices = [MONTH_CHOICE_NEXT]
    if late_month_available(today, cfg):
        choices.append(MONTH_CHOICE_LATE)
    plans = {choice: compute_plan(clock, cfg, month_choice=choice) for choice in choices}
    mid = float(cfg.get("premium_mid") or 1000.0)
    ready: List[Tuple[float, int, str, Dict[str, Any]]] = []
    for choice, plan in plans.items():
        premium = plan.get("premium") or {}
        value = premium.get("value")
        if plan.get("can_create") and value is not None and premium.get("ok"):
            recommended = 0 if choice == plan.get("recommended_month_choice") else 1
            ready.append((abs(float(value) - mid), recommended, choice, plan))
    if ready:
        ready.sort()
        chosen = ready[0]
        return {
            "ok": True,
            "retry": False,
            "month_choice": chosen[2],
            "plan": chosen[3],
            "message": f"Selected {chosen[2]} with premium {fmt_num(chosen[3]['premium']['value'])}.",
        }
    retry = any(_missing_market_data(plan) for plan in plans.values())
    messages = [str(plan.get("message") or "") for plan in plans.values()]
    return {
        "ok": False,
        "retry": retry,
        "month_choice": None,
        "plan": next(iter(plans.values()), None),
        "message": " ".join(m for m in messages if m) or "No far-month expiry passed the premium check.",
    }


def run_scheduled_paper_entry(
    now: Optional[datetime] = None,
    cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG,
) -> Dict[str, Any]:
    """Create today's paper Safe Calendar when the far-month premium gate passes."""
    clock = mlo.ist_now(now)
    today = clock.date()
    if not is_trading_day(today):
        return {"ok": True, "created": False, "retry": False, "message": "Not a trading day."}
    with _ENTRY_LOCK:
        if paper_safe_calendar_created_on(today):
            _ENTRY_DECIDED["day"] = today
            return {
                "ok": True,
                "created": False,
                "retry": False,
                "message": "Paper Safe Calendar already recorded for today.",
            }
        if _ENTRY_DECIDED.get("day") == today:
            return {
                "ok": True,
                "created": False,
                "retry": False,
                "message": "Today's Safe Calendar paper entry was already decided.",
            }
        decision = pick_scheduled_month_choice(clock, cfg)
        if not decision.get("ok"):
            if not decision.get("retry"):
                _ENTRY_DECIDED["day"] = today
            return {
                "ok": True,
                "created": False,
                "retry": bool(decision.get("retry")),
                "message": decision.get("message"),
                "preview": decision.get("plan"),
            }
        created = create_safe_calendar(None, clock, cfg, month_choice=decision["month_choice"])
        if created.get("created"):
            _ENTRY_DECIDED["day"] = today
        elif not _missing_market_data(created.get("preview") or {}):
            _ENTRY_DECIDED["day"] = today
        created["retry"] = (not created.get("created")) and _missing_market_data(created.get("preview") or {})
        created["month_choice"] = decision["month_choice"]
        return created
