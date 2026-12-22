"""Safe Calendar-NIFTY: a five-leg NIFTY Calendar built from spot, India VIX, and listed expiries.

The button records a journal trade (trade_type CALENDAR, strategy_tag
SAFE_CALENDAR). No broker order is placed.

Expiries come from the Upstox instrument master, so holiday-shifted dates are
the listed ones (26 Jan 2027 Republic Day → 25 Jan 2027 contract):

- next weekly: the soonest listed NIFTY expiry after today. The monthly contract
  counts as that week's expiry. On an expiry day the following one is used, so
  no sell leg expires the day it is opened.
- next month: the monthly contract after the current front month. The front
  month is the first monthly expiry on or after today, so on 21 Dec 2026 this is
  25 Jan 2027. Once December's monthly has expired (30-31 Dec) the front month
  is January and next month rolls to February.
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
}

PREMIUM_UNIT_NOTE = "Premium is in option points per unit (PE LTP + CE LTP), not rupees per lot."

_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
_HOLIDAY_LOCK = threading.Lock()
_HOLIDAY_CACHE: Dict[int, Tuple[date, frozenset]] = {}
_VIX_LOCK = threading.Lock()
_VIX_CACHE: Dict[str, Any] = {"day": None, "closes": [], "tried_at": 0.0}
_VIX_RETRY_SECONDS = 300.0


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


def next_weekly_expiry(listed: Sequence[date], today: date) -> Optional[date]:
    upcoming = sorted(d for d in listed if d > today)
    return upcoming[0] if upcoming else None


def next_month_expiry(monthly: Sequence[date], today: date) -> Optional[date]:
    upcoming = sorted(d for d in monthly if d >= today)
    return upcoming[1] if len(upcoming) >= 2 else None


def plan_legs(
    spot: float,
    today: date,
    listed: Sequence[date],
    monthly: Sequence[date],
    cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG,
) -> Tuple[int, List[Dict[str, Any]], List[str]]:
    """(ATM, legs, problems). Legs carry side, right, strike, expiry, and lots."""
    atm = atm_strike(spot, int(cfg["strike_step"]))
    weekly = next_weekly_expiry(listed, today)
    month = next_month_expiry(monthly, today)
    problems: List[str] = []
    if month is None:
        problems.append("No next-month NIFTY monthly expiry is listed in the instrument master.")
    if weekly is None:
        problems.append("No upcoming NIFTY weekly expiry is listed in the instrument master.")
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


def vix_series(live: Optional[float], closes: Sequence[Tuple[date, float]], *, session_started: bool) -> Dict[str, Any]:
    """Previous two closes then today's live value, oldest first.

    Before the open (or on a holiday) today has no value yet, so the last three
    closes are shown and the newest is labelled as the last close.
    """
    closes = sorted(closes)
    points: List[Dict[str, Any]] = []
    if session_started:
        for day, close in closes[-2:]:
            points.append({"date": day.isoformat(), "value": close, "kind": "close"})
        if live is not None:
            points.append({"date": None, "value": float(live), "kind": "live"})
    else:
        for day, close in closes[-3:]:
            points.append({"date": day.isoformat(), "value": close, "kind": "close"})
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
    name = f"Exit Safe Calendar-NIFTY #{trade.get('trade_no') if trade.get('trade_no') is not None else '?'}"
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
    started = _session_started(clock)
    closes = vix_closes_before(today)
    series = vix_series(vix_live, closes, session_started=started)
    for trade in safe:
        view = trade.setdefault("safe_calendar", {})
        if not view.get("expiry_text"):
            view.update(trade_expiries(trade.get("legs") or [], today))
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


def compute_plan(now: Optional[datetime] = None, cfg: Dict[str, Any] = SAFE_CALENDAR_CONFIG) -> Dict[str, Any]:
    """Dry run: legs, prices, VIX and premium checks. Nothing is written."""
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
        "legs": [],
        "vix": vix_gate(vix, cfg),
        "premium": None,
        "config": {
            "vix_min": cfg["vix_min"],
            "vix_max": cfg["vix_max"],
            "premium_min": cfg["premium_min"],
            "premium_max": cfg["premium_max"],
            "premium_unit_note": PREMIUM_UNIT_NOTE,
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
        atm, legs, expiry_problems = plan_legs(spot, today, listed, monthly, cfg)
        plan["atm"] = atm
        if listed:
            data_problems.extend(expiry_problems)
        for leg in legs:
            if leg["expiry"] is None:
                continue
            try:
                contract = mlo.resolve_option_contract(instrument, leg["strike"], leg["option_type"], leg["expiry"])
            except mlo.MultiLegValidationError as exc:
                data_problems.append(f"Contract not found for {leg['option_type']} {leg['strike']} {fmt_day(leg['expiry'])}: {exc}")
                continue
            leg["instrument_key"] = contract["instrument_key"]
            leg["contract_lot_size"] = int(contract["lot_size"])
            leg["qty"] = leg["lots"] * int(contract["lot_size"])
            listed_exp = contract.get("expiry")
            if isinstance(listed_exp, date) and not isinstance(listed_exp, datetime):
                leg["expiry"] = listed_exp
        keys = [leg["instrument_key"] for leg in legs if leg.get("instrument_key")]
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
        by_no = {leg["leg"]: leg for leg in legs}
        first, second = (by_no.get(n) for n in cfg["premium_legs"])
        if first and second:
            plan["premium"] = premium_gate(first, second, cfg)
        months = [leg["expiry"] for leg in legs if leg["expiry_kind"] == "NEXT_MONTH" and leg["expiry"]]
        weeks = [leg["expiry"] for leg in legs if leg["expiry_kind"] == "NEXT_WEEKLY" and leg["expiry"]]
        plan["next_month_expiry"] = months[0].isoformat() if months else None
        plan["weekly_expiry"] = weeks[0].isoformat() if weeks else None
    gate_problems = []
    if not plan["vix"]["ok"]:
        gate_problems.append(plan["vix"]["message"])
    if plan["premium"] is not None and not plan["premium"]["ok"]:
        if plan["premium"]["value"] is not None:
            gate_problems.append(plan["premium"]["message"])
    problems = gate_problems + list(dict.fromkeys(data_problems))
    if not market_open:
        problems.append(
            "NSE market is closed (trading days 09:15–15:30 IST). Prices shown are the last traded prices."
        )
    plan["problems"] = problems
    plan["can_create"] = not problems
    plan["signature"] = _signature(legs) if legs else ""
    plan["legs"] = [
        {
            **{k: v for k, v in leg.items() if k != "expiry"},
            "expiry": leg["expiry"].isoformat() if leg.get("expiry") else None,
            "expiry_label": fmt_day(leg.get("expiry")),
        }
        for leg in legs
    ]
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
) -> Dict[str, Any]:
    """Re-run the plan with fresh prices and record the trade only when every check passes."""
    clock = mlo.ist_now(now)
    plan = compute_plan(clock, cfg)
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
        "message": f"Created Safe Calendar-NIFTY #{no if no is not None else ''} (journal only, no broker order).",
        "trade": trade,
        "preview": plan,
    }
