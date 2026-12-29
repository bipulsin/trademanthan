"""Manual multi-leg options journal (Straddle, Short Strangle, Iron Fly, Iron Condor, Ladder, Calendar).

PnL sign
--------
direction_sign is +1 for BUY and -1 for SELL.

    leg_pnl = (exit_or_ltp - entry_price) * direction_sign * qty

A long option profits when the premium rises: (ltp - entry) * qty.
A short option profits when the premium falls: (entry - ltp) * qty,
which is the same formula with direction_sign = -1.

For index/equity/MCX, qty is the integer lot_size. For crypto (Bitcoin /
Ethereum), lot_size is Delta lots and qty = lots × contract size
(0.001 BTC / 0.01 ETH).

Trade PnL is the sum of leg PnLs. A leg with both exit_price and exit_time
is marked at the exit price. Other legs stay marked to LTP. Saving a partial
exit leaves the trade ACTIVE. Close requires every leg to be exited.

Ladder is different. The main leg has no exit of its own. Each EXIT leg's
price is an exit of the main entry (the first non-exit BUY, else the first
non-exit leg). A priced exit is (exit − entry) × qty when the main is BUY,
and (entry − exit) × qty when the main is SELL. Trade PnL is the sum of those
exits, plus live LTP on quantity that no exit leg has taken yet.

Calendar legs each carry their own expiry (two or more distinct expiries).
The header expiry is derived: the nearest expiry among legs that are still
open and not yet expired, so DTE, the future LTP, and the ticker follow the
near month. Legs are never auto-settled: an expired near leg stays open on
its last LTP until its exit is recorded, while far legs keep marking live.
"""
from __future__ import annotations

import calendar
import logging
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import pytz
from sqlalchemy import text

from backend.database import SessionLocal, engine
from backend.services.multi_leg_crypto import (
    CRYPTO_INSTRUMENTS,
    contract_qty_per_lot,
    crypto_spot_ltps,
    effective_position_qty,
    fetch_crypto_deltas,
    fetch_crypto_ltps,
    is_crypto_instrument,
    listed_crypto_expiries,
    resolve_crypto_option_contract,
    split_upstox_and_delta_keys,
)
from backend.services.upstox_service import NSE_KNOWN_HOLIDAYS

logger = logging.getLogger(__name__)

IST = pytz.timezone("Asia/Kolkata")

TRADE_TYPES = ("STRADDLE", "SHORT_STRANGLE", "IRON_FLY", "IRON_CONDOR", "LADDER", "CALENDAR")
# UNCLASSIFIED is written by Upstox sync (and kept on edit). Manual create still
# goes through assert_min_legs, which only accepts TRADE_TYPES.
ACCEPTED_TRADE_TYPES = TRADE_TYPES + ("UNCLASSIFIED",)
# Types whose legs may sit on different expiries. The header expiry is derived from the legs.
MULTI_EXPIRY_TRADE_TYPES = ("CALENDAR",)
# multi_leg_trades.strategy_tag: a named recipe on top of trade_type. Set only by
# its own create endpoint; Edit never changes it.
# multi_leg_trades.is_paper: True only for Safe Calendar-NIFTY forward tests.
# Edit and close leave the flag alone. Existing rows default to LIVE (false).
SAFE_CALENDAR_TAG = "SAFE_CALENDAR"
STRATEGY_TAGS = (SAFE_CALENDAR_TAG,)
INDIA_VIX_KEY = "NSE_INDEX|India VIX"
VIX_SPOT_NAME = "INDIA_VIX"
_TRADE_TYPE_ERROR = (
    "trade_type must be STRADDLE, SHORT_STRANGLE, IRON_FLY, IRON_CONDOR, LADDER, or CALENDAR"
)
# Ladder is one or more legs. It does not use the paired CE/PE template.
MIN_LEGS = {
    "STRADDLE": 2,
    "SHORT_STRANGLE": 2,
    "IRON_FLY": 4,
    "IRON_CONDOR": 4,
    "LADDER": 1,
    "CALENDAR": 2,
}
SIDES = ("BUY", "SELL")
OPTION_TYPES = ("CE", "PE")
QUALIFIERS = ("MAIN", "WING", "ADJ", "EXIT")
# Spot must clear the green-zone strike by this many points before an adjustment alert.
GREEN_ZONE_BUFFER = 50
# Straddle / Short Strangle LTP skew: max(CE, PE) / min(CE, PE) on the latest active Main/Adj pair.
STRADDLE_LTP_RATIO_THRESHOLD = 3.0
# Types that use the CE/PE premium ratio adjustment alert (same 3× threshold).
LTP_RATIO_TRADE_TYPES = ("STRADDLE", "SHORT_STRANGLE")
# Adjustment / exit-adj banner, sound, and ticker line stay live this long after first fire.
ALERT_ACTIVE_WINDOW = timedelta(hours=24)
STATUSES = ("ACTIVE", "CLOSED")
_COMPACT_TYPES = {
    "STRADDLE": "Straddle",
    "SHORT_STRANGLE": "ShortStrangle",
    "IRON_FLY": "IronFly",
    "IRON_CONDOR": "IronCondor",
    "LADDER": "Ladder",
    "CALENDAR": "Calendar",
    "UNCLASSIFIED": "Unclassified",
}

# Same weekday as UpstoxService.get_monthly_expiry (last Tuesday, 2025+ NSE monthly).
_NSE_EXPIRY_WEEKDAY = 1  # Tuesday
# No MCX monthly-option calendar function exists in this repo. When the
# instrument master has no listed expiries, fall back to last Thursday.
_MCX_EXPIRY_WEEKDAY = 3  # Thursday
# New-trade default: nearest expiry whose DTE (expiry − today IST) is at least this.
MIN_SUGGESTED_DTE = 40

INDEX_INSTRUMENTS = ("NIFTY", "BANKNIFTY", "SENSEX")
_BSE_INDEXES = {"SENSEX", "BANKEX"}

_MIGRATION = Path(__file__).resolve().parents[1] / "migrations" / "add_multi_leg_trades.sql"
_ENSURED = False
_MASTER_LOCK = threading.Lock()
_MASTER_CACHE: Dict[str, Any] = {"rows_by_und": {}, "loaded_at": 0.0}
_MASTER_TTL = 600.0
_ENCODED_QUOTE_MAP: Dict[str, Any] = {"index_id": None, "map": {}}
_QUOTE_REFRESH_LOCK = threading.Lock()
_QUOTE_REFRESH_CACHE: Dict[str, Any] = {"at": 0.0, "payload": None}
_QUOTE_REFRESH_TTL = 3.0


class MultiLegValidationError(ValueError):
    """User-facing journal validation failure (HTTP 400)."""


class MultiLegNotFound(MultiLegValidationError):
    """Missing trade (HTTP 404)."""


def direction_sign(side: str) -> int:
    """BUY = +1, SELL = -1. See module docstring."""
    s = str(side or "").strip().upper()
    if s == "BUY":
        return 1
    if s == "SELL":
        return -1
    raise MultiLegValidationError("side must be BUY or SELL")


def leg_pnl(
    side: str,
    entry_price: Any,
    mark: Any,
    lot_size: Any,
    *,
    instrument: Any = None,
) -> Optional[float]:
    """(mark - entry) × direction_sign × qty. None when the mark is missing.

    ``lot_size`` is the journal lots field. Crypto converts lots to underlying
    qty (Bitcoin 1 lot = 0.001); other underlyings use the integer lot count.
    """
    entry = _as_float(entry_price)
    px = _as_float(mark)
    qty = effective_position_qty(instrument, lot_size)
    if entry is None or px is None or qty is None or qty <= 0:
        return None
    return (px - entry) * direction_sign(side) * qty


def trade_pnl(leg_pnls: Iterable[Optional[float]]) -> Optional[float]:
    vals = [float(p) for p in leg_pnls if p is not None]
    if not vals:
        return None
    return float(sum(vals))


def _normalize_trade_type(trade_type: Any) -> str:
    kind = str(trade_type or "").strip().upper().replace(" ", "_").replace("-", "")
    if kind == "IRONFLY":
        return "IRON_FLY"
    if kind == "IRONCONDOR":
        return "IRON_CONDOR"
    if kind == "SHORTSTRANGLE":
        return "SHORT_STRANGLE"
    return kind


def uses_ltp_ratio(trade_type: Any) -> bool:
    return _normalize_trade_type(trade_type) in LTP_RATIO_TRADE_TYPES


def is_multi_expiry_type(trade_type: Any) -> bool:
    return _normalize_trade_type(trade_type) in MULTI_EXPIRY_TRADE_TYPES


def strategy_tag_of(trade: Dict[str, Any]) -> Optional[str]:
    token = str((trade or {}).get("strategy_tag") or "").strip().upper()
    return token if token in STRATEGY_TAGS else None


def is_safe_calendar(trade: Dict[str, Any]) -> bool:
    return (
        strategy_tag_of(trade) == SAFE_CALENDAR_TAG
        and _normalize_trade_type((trade or {}).get("trade_type")) == "CALENDAR"
    )


def leg_expired(leg: Dict[str, Any], today: Optional[date] = None) -> bool:
    """Open leg whose own expiry is before today (IST). Exited legs are never 'expired'."""
    if leg_is_exited(leg):
        return False
    exp = _parse_date(leg.get("leg_expiry_date") or leg.get("expiry"))
    if exp is None:
        return False
    return exp < (today or ist_today())


def calendar_expiry_summary(
    legs: Sequence[Dict[str, Any]],
    *,
    today: Optional[date] = None,
    fallback: Any = None,
) -> Dict[str, Any]:
    """Expiries across a multi-expiry trade's legs.

    ``nearest_expiry`` is the soonest expiry among open legs that has not passed.
    When every open leg has expired it is the latest of those; with no open legs
    it is the latest leg expiry, else ``fallback``.
    """
    as_of = today or ist_today()
    all_exp: set = set()
    open_exp: set = set()
    expired_open = 0
    for leg in legs or []:
        exp = _parse_date(leg.get("leg_expiry_date") or leg.get("expiry"))
        if exp is None:
            continue
        all_exp.add(exp)
        if leg_is_exited(leg):
            continue
        open_exp.add(exp)
        if exp < as_of:
            expired_open += 1
    upcoming = sorted(e for e in open_exp if e >= as_of)
    if upcoming:
        nearest: Optional[date] = upcoming[0]
    elif open_exp:
        nearest = max(open_exp)
    elif all_exp:
        nearest = max(all_exp)
    else:
        nearest = _parse_date(fallback)
    return {
        "expiries": sorted(all_exp),
        "open_expiries": sorted(open_exp),
        "nearest_expiry": nearest,
        "expired_open_legs": expired_open,
    }


def compact_trade_type(trade_type: Any) -> str:
    """Same short names as the ticker PnL line: IronFly, IronCondor, Straddle, Unclassified."""
    return _COMPACT_TYPES.get(_normalize_trade_type(trade_type), "")


def default_leg_slots(trade_type: Any) -> List[Dict[str, str]]:
    """Qualifier and CE/PE for the first legs when a new trade's type is chosen.

    Iron Fly and Iron Condor: Main CE, Main PE, Wing CE, Wing PE.
    Straddle: Main CE, Main PE. Legs added past this list default to Adj.
    Ladder has no paired template; the caller supplies each leg.
    """
    kind = _normalize_trade_type(trade_type)
    if kind in ("IRON_FLY", "IRON_CONDOR"):
        return [
            {"qualifier": "MAIN", "option_type": "CE"},
            {"qualifier": "MAIN", "option_type": "PE"},
            {"qualifier": "WING", "option_type": "CE"},
            {"qualifier": "WING", "option_type": "PE"},
        ]
    if kind in ("STRADDLE", "SHORT_STRANGLE"):
        return [
            {"qualifier": "MAIN", "option_type": "CE"},
            {"qualifier": "MAIN", "option_type": "PE"},
        ]
    if kind == "CALENDAR":
        # Near and far Main on the same right; each leg picks its own expiry.
        return [
            {"qualifier": "MAIN", "option_type": "CE"},
            {"qualifier": "MAIN", "option_type": "CE"},
        ]
    return []


def adjustment_alert_text(trade_type: Any, instrument: Any, *, exit: bool = False) -> str:
    compact = compact_trade_type(trade_type)
    name = str(instrument or "").strip()
    if not compact or not name:
        return ""
    suffix = "Exit Adjustment" if exit else "Adjustment"
    return f"{compact} - {name} {suffix}"


def _leg_entry_sort_key(leg: Dict[str, Any]) -> Tuple[float, str]:
    """Newest entry_time wins; missing times sort as oldest."""
    dt = _parse_dt(leg.get("entry_time"))
    stamp = dt.timestamp() if dt is not None else float("-inf")
    return (stamp, str(leg.get("id") or ""))


def straddle_ratio_leg(
    legs: Sequence[Dict[str, Any]], option_type: str
) -> Optional[Dict[str, Any]]:
    """Most recently entered still-active Main/Adj leg of the given CE/PE side.

    Wings and exited legs are ignored. Adj wins when it is newer than Main.
    Blank/null qualifier (Upstox sync / legacy rows) counts as Main.
    """
    want = str(option_type or "").strip().upper()
    candidates: List[Dict[str, Any]] = []
    for leg in legs or []:
        if leg_is_exited(leg):
            continue
        # Sync-created straddles leave qualifier null; treat as MAIN for ratio.
        role = str(leg.get("qualifier") or "").strip().upper() or "MAIN"
        if role not in ("MAIN", "ADJ"):
            continue
        if str(leg.get("option_type") or "").strip().upper() != want:
            continue
        candidates.append(leg)
    if not candidates:
        return None
    return max(candidates, key=_leg_entry_sort_key)


def straddle_ltp_ratio(legs: Sequence[Dict[str, Any]]) -> Optional[float]:
    """max(CE_LTP, PE_LTP) / min(CE_LTP, PE_LTP) for the active ratio pair."""
    ce = straddle_ratio_leg(legs, "CE")
    pe = straddle_ratio_leg(legs, "PE")
    if ce is None or pe is None:
        return None
    ce_ltp = _as_float(ce.get("ltp"))
    pe_ltp = _as_float(pe.get("ltp"))
    if ce_ltp is None or pe_ltp is None or ce_ltp <= 0 or pe_ltp <= 0:
        return None
    lo = min(ce_ltp, pe_ltp)
    hi = max(ce_ltp, pe_ltp)
    return hi / lo


def straddle_adjustment_due(legs: Sequence[Dict[str, Any]]) -> bool:
    ratio = straddle_ltp_ratio(legs)
    return ratio is not None and ratio >= STRADDLE_LTP_RATIO_THRESHOLD


def green_zone_adjustment(spot: Any, green_zone_ce: Any, green_zone_pe: Any) -> bool:
    """True when both green zones are set and spot is outside either band.

    Above green_zone_ce + 50, or below green_zone_pe - 50. The +50 / -50
    points themselves do not fire. Spot between the bands does not fire.
    """
    ce = _as_float(green_zone_ce)
    pe = _as_float(green_zone_pe)
    px = _as_float(spot)
    if ce is None or pe is None or px is None:
        return False
    return px > ce + GREEN_ZONE_BUFFER or px < pe - GREEN_ZONE_BUFFER


def _main_strike(legs: Sequence[Dict[str, Any]], option_type: str) -> Optional[float]:
    want = str(option_type or "").strip().upper()
    for leg in legs or []:
        if str(leg.get("qualifier") or "").strip().upper() != "MAIN":
            continue
        if str(leg.get("option_type") or "").strip().upper() != want:
            continue
        return _as_float(leg.get("strike_price"))
    return None


def exit_adjustment_due(spot: Any, legs: Sequence[Dict[str, Any]]) -> bool:
    """CE Adj still open and spot above the PE Main strike, or PE Adj still open and spot below the CE Main strike."""
    px = _as_float(spot)
    if px is None:
        return False
    pe_main = _main_strike(legs, "PE")
    ce_main = _main_strike(legs, "CE")
    for leg in legs or []:
        if str(leg.get("qualifier") or "").strip().upper() != "ADJ":
            continue
        if leg_is_exited(leg):
            continue
        right = str(leg.get("option_type") or "").strip().upper()
        if right == "CE" and pe_main is not None and px > pe_main:
            return True
        if right == "PE" and ce_main is not None and px < ce_main:
            return True
    return False


def ist_today(now: Optional[datetime] = None) -> date:
    """Current calendar day in Asia/Kolkata."""
    return ist_now(now).date()


def ist_now(now: Optional[datetime] = None) -> datetime:
    """Aware datetime in Asia/Kolkata."""
    clock = now or datetime.now(IST)
    if clock.tzinfo is None:
        return IST.localize(clock)
    return clock.astimezone(IST)


def _coerce_first_triggered_at(
    first_triggered_at: Any,
    first_date: Any = None,
) -> Optional[datetime]:
    """Prefer timestamptz; fall back to IST midnight of a legacy date-only column."""
    stamped = _parse_dt(first_triggered_at)
    if stamped is not None:
        return stamped
    day = _parse_date(first_date)
    if day is None:
        return None
    return IST.localize(datetime(day.year, day.month, day.day))


def scope_alert_to_first_trigger_window(
    condition: bool,
    first_triggered_at: Any,
    *,
    first_date: Any = None,
    now: Optional[datetime] = None,
) -> Tuple[bool, Optional[datetime], bool]:
    """Show an alert while the condition is true and within 24h of first fire.

    Returns ``(show, new_first_triggered_at, dirty)``. When the condition
    clears, ``new_first_triggered_at`` is None so a later re-trigger starts a
    fresh 24h window. Legacy date-only rows use IST midnight of that date.
    After 24h the stored stamp is kept (show stays false) until the condition
    clears — that prevents an immediate re-fire while the breach persists.
    """
    clock = ist_now(now)
    had_ts = _parse_dt(first_triggered_at) is not None
    stored = _coerce_first_triggered_at(first_triggered_at, first_date)
    if not condition:
        if stored is None:
            return False, None, False
        return False, None, True
    if stored is None:
        return True, clock, True
    show = clock < stored + ALERT_ACTIVE_WINDOW
    # Backfill timestamptz when we only had a legacy date-only column.
    dirty = not had_ts
    return show, stored, dirty


def scope_alert_to_first_ist_day(
    condition: bool,
    first_date: Any,
    *,
    today: Optional[date] = None,
    now: Optional[datetime] = None,
    first_triggered_at: Any = None,
) -> Tuple[bool, Optional[date], bool]:
    """Backward-compatible wrapper around the 24h first-trigger window.

    ``today`` is accepted for older tests; when set without ``now``, noon IST
    on that day is used so same-day vs next-day cases stay deterministic.
    """
    clock = now
    if clock is None and today is not None:
        clock = IST.localize(datetime(today.year, today.month, today.day, 12, 0, 0))
    show, stamped, dirty = scope_alert_to_first_trigger_window(
        condition,
        first_triggered_at,
        first_date=first_date,
        now=clock,
    )
    day = stamped.astimezone(IST).date() if stamped is not None else None
    return show, day, dirty


def _persist_alert_first_triggers(
    updates: Sequence[Tuple[str, Optional[datetime], Optional[datetime]]],
) -> None:
    """Write adj / exit first-trigger timestamps (+ IST dates). Best-effort."""
    rows: List[Tuple[str, Optional[datetime], Optional[datetime]]] = []
    for trade_id, adj_at, exit_at in updates or []:
        tid = str(trade_id or "").strip()
        if not tid:
            continue
        try:
            uuid.UUID(tid)
        except ValueError:
            continue
        rows.append((tid, adj_at, exit_at))
    if not rows:
        return
    try:
        with engine.begin() as conn:
            for tid, adj_at, exit_at in rows:
                adj_day = adj_at.astimezone(IST).date() if adj_at is not None else None
                exit_day = exit_at.astimezone(IST).date() if exit_at is not None else None
                conn.execute(
                    text(
                        """
                        UPDATE multi_leg_trades SET
                            adj_alert_first_date = :adj_day,
                            exit_adj_alert_first_date = :exit_day,
                            adj_alert_first_triggered_at = :adj_at,
                            exit_adj_alert_first_triggered_at = :exit_at,
                            updated_at = NOW()
                        WHERE id = CAST(:id AS uuid)
                        """
                    ),
                    {
                        "id": tid,
                        "adj_day": adj_day,
                        "exit_day": exit_day,
                        "adj_at": adj_at,
                        "exit_at": exit_at,
                    },
                )
    except Exception:
        logger.info("multi_leg alert first-trigger persist failed", exc_info=True)


def _persist_alert_first_dates(
    updates: Sequence[Tuple[str, Optional[date], Optional[date]]],
) -> None:
    """Legacy date-only writer; prefer ``_persist_alert_first_triggers``."""
    stamped: List[Tuple[str, Optional[datetime], Optional[datetime]]] = []
    for trade_id, adj_day, exit_day in updates or []:
        adj_at = (
            IST.localize(datetime(adj_day.year, adj_day.month, adj_day.day))
            if adj_day is not None
            else None
        )
        exit_at = (
            IST.localize(datetime(exit_day.year, exit_day.month, exit_day.day))
            if exit_day is not None
            else None
        )
        stamped.append((trade_id, adj_at, exit_at))
    _persist_alert_first_triggers(stamped)


def _trade_needs_spot(trade: Dict[str, Any]) -> bool:
    if str(trade.get("status") or "ACTIVE").strip().upper() != "ACTIVE":
        return False
    if is_crypto_instrument(trade.get("instrument")):
        return True
    # Calendar payoff values far legs off the underlying price.
    if is_multi_expiry_type(trade.get("trade_type")):
        return True
    if _as_float(trade.get("green_zone_ce")) is not None or _as_float(trade.get("green_zone_pe")) is not None:
        return True
    for leg in trade.get("legs") or []:
        if str(leg.get("qualifier") or "").strip().upper() == "ADJ" and not leg_is_exited(leg):
            return True
    return False


def assert_min_legs(trade_type: str, leg_count: int) -> None:
    kind = _normalize_trade_type(trade_type)
    if kind not in MIN_LEGS:
        raise MultiLegValidationError(_TRADE_TYPE_ERROR)
    need = MIN_LEGS[kind]
    n = int(leg_count)
    if n < need:
        raise MultiLegValidationError(
            f"{kind} needs at least {need} legs (got {n})"
        )


def leg_is_exited(leg: Dict[str, Any]) -> bool:
    """Closed for PnL only when both exit price and exit time are present."""
    return _as_float(leg.get("exit_price")) is not None and _parse_dt(leg.get("exit_time")) is not None


def close_block_reason(legs: Sequence[Dict[str, Any]]) -> Optional[str]:
    if not legs:
        return "trade has no legs"
    missing = [i for i, leg in enumerate(legs, start=1) if not leg_is_exited(leg)]
    if missing:
        return (
            "close requires every leg to have exit_price and exit_time; "
            f"missing on leg(s) {', '.join(str(i) for i in missing)}"
        )
    return None


def assert_ready_to_close(legs: Sequence[Dict[str, Any]]) -> None:
    reason = close_block_reason(legs)
    if reason:
        raise MultiLegValidationError(reason)


def status_after_save(*, closing: bool, legs: Sequence[Dict[str, Any]]) -> str:
    """Edit / partial exit stays ACTIVE. Only an explicit close flips to CLOSED."""
    if closing:
        assert_ready_to_close(legs)
        return "CLOSED"
    return "ACTIVE"


def _qualifier_token(leg: Dict[str, Any]) -> str:
    return str(leg.get("qualifier") or "").strip().upper()


def _lot_qty(leg: Dict[str, Any]) -> int:
    qty = _as_int(leg.get("lot_size"))
    if qty is None or qty <= 0:
        return 0
    return qty


def apply_ladder_exit_balance(legs: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Account for every still-open BUY lot on the last exited EXIT leg.

    Open BUY quantity is the sum of lot sizes on BUY legs that are not EXIT
    and are not themselves exited. Exit quantity is the sum of lot sizes on
    EXIT legs that have both an exit price and an exit time. When the exit
    quantity is short, the difference is added to the last such EXIT leg.

    If no EXIT leg has both price and time, this raises and does not invent a
    price. Lots on legs that are still open are left unchanged.
    """
    rows = [dict(leg) for leg in (legs or [])]
    open_buy = 0
    for leg in rows:
        if _qualifier_token(leg) == "EXIT":
            continue
        if str(leg.get("side") or "").strip().upper() != "BUY":
            continue
        # A stored exit on the main leg is leftover from the old per-leg box.
        # Ladder exits live on EXIT rows, so that stored exit does not close the main.
        open_buy += _lot_qty(leg)
    exited_at = [
        i for i, leg in enumerate(rows)
        if _qualifier_token(leg) == "EXIT" and leg_is_exited(leg)
    ]
    if not exited_at:
        raise MultiLegValidationError(
            "ladder close needs an exit leg with exit price and exit time"
        )
    exited_qty = sum(_lot_qty(rows[i]) for i in exited_at)
    if exited_qty < open_buy:
        last = exited_at[-1]
        rows[last]["lot_size"] = _lot_qty(rows[last]) + (open_buy - exited_qty)
    return rows


def mark_price(leg: Dict[str, Any]) -> Optional[float]:
    if leg_is_exited(leg):
        return _as_float(leg.get("exit_price"))
    return _as_float(leg.get("ltp"))


def leg_pnl_from_row(leg: Dict[str, Any], *, instrument: Any = None) -> Optional[float]:
    return leg_pnl(
        leg.get("side"),
        leg.get("entry_price"),
        mark_price(leg),
        leg.get("lot_size"),
        instrument=instrument if instrument is not None else leg.get("instrument"),
    )


def ladder_anchor_leg(legs: Sequence[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Open ladder entry: the first non-EXIT BUY, else the first non-EXIT leg."""
    non_exit = [leg for leg in (legs or []) if _qualifier_token(leg) != "EXIT"]
    for leg in non_exit:
        if str(leg.get("side") or "").strip().upper() == "BUY":
            return leg
    return non_exit[0] if non_exit else None


def ladder_exit_leg_pnl(main_side: Any, main_entry: Any, exit_price: Any, qty: Any) -> Optional[float]:
    """One ladder exit against the main entry.

    BUY main: (exit − entry) × qty. SELL main: (entry − exit) × qty.
    """
    entry = _as_float(main_entry)
    px = _as_float(exit_price)
    lot = _as_int(qty)
    if entry is None or px is None or lot is None or lot <= 0:
        return None
    side = str(main_side or "").strip().upper()
    if side == "BUY":
        return (px - entry) * lot
    if side == "SELL":
        return (entry - px) * lot
    return None


def _ladder_typed_exit_price(leg: Dict[str, Any], anchor_entry: Optional[float]) -> Optional[float]:
    """Premium typed on an EXIT leg.

    That premium is exit_price. Older screens saved it in entry_price and left
    exit_price empty. An entry equal to the main entry is not an exit fill,
    and a placeholder 0 is not one either.
    """
    px = _as_float(leg.get("exit_price"))
    if px is not None:
        return px
    typed = _as_float(leg.get("entry_price"))
    if typed is None or typed == 0:
        return None
    if anchor_entry is not None and abs(typed - anchor_entry) <= 1e-9:
        return None
    return typed


def finalize_ladder_legs(legs: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Price a ladder from the main entry. Exit-leg prices are exits, not entries.

    Non-exit legs drop any stored exit price and exit time. Each priced EXIT
    leg keeps the main entry as its entry and its own price as the exit.
    Unpriced exit slots add nothing. Quantity still open is marked to the main
    leg's LTP and is not counted again on an exit leg.
    """
    rows = [dict(leg) for leg in (legs or [])]
    anchor = ladder_anchor_leg(rows)
    anchor_entry = _as_float(anchor.get("entry_price")) if anchor else None
    anchor_side = str(anchor.get("side") or "").strip().upper() if anchor else ""
    anchor_time = anchor.get("entry_time") if anchor else None
    filled_qty = 0
    for leg in rows:
        if _qualifier_token(leg) != "EXIT":
            leg["exit_price"] = None
            leg["exit_time"] = None
            leg["leg_pnl"] = None
            leg["exited"] = False
            continue
        mark = _ladder_typed_exit_price(leg, anchor_entry)
        if mark is None:
            leg["leg_pnl"] = None
            leg["exited"] = False
            continue
        # Older rows stored the exit clock on entry_time and left exit_time empty.
        if leg.get("exit_time") in (None, "") and _as_float(leg.get("exit_price")) is None:
            if leg.get("entry_time") not in (None, ""):
                leg["exit_time"] = leg.get("entry_time")
        leg["exit_price"] = mark
        if anchor_entry is not None:
            leg["entry_price"] = anchor_entry
        if anchor_time is not None:
            leg["entry_time"] = anchor_time
        qty = _lot_qty(leg)
        leg["leg_pnl"] = ladder_exit_leg_pnl(anchor_side, anchor_entry, mark, qty)
        filled_qty += qty
        leg["exited"] = leg_is_exited(leg)
    if anchor is not None and anchor_entry is not None:
        remain = _lot_qty(anchor) - filled_qty
        if remain < 0:
            remain = 0
        ltp = _as_float(anchor.get("ltp"))
        if remain > 0 and ltp is not None:
            anchor["leg_pnl"] = ladder_exit_leg_pnl(anchor_side, anchor_entry, ltp, remain)
        else:
            anchor["leg_pnl"] = None
    return rows


def _drop_blank_ladder_exits(legs: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Drop EXIT rows that have no exit premium and no real entry."""
    kept: List[Dict[str, Any]] = []
    for leg in legs or []:
        if _qualifier_token(leg) != "EXIT":
            kept.append(leg)
            continue
        if _as_float(leg.get("exit_price")) is not None:
            kept.append(leg)
            continue
        entry = _as_float(leg.get("entry_price"))
        if entry is None or entry == 0:
            continue
        kept.append(leg)
    return kept


def _as_float(raw: Any) -> Optional[float]:
    if raw is None or str(raw).strip() == "":
        return None
    try:
        return float(raw)
    except (TypeError, ValueError):
        return None


def _uuid_or_none(raw: Any) -> Optional[str]:
    if raw is None or str(raw).strip() == "":
        return None
    try:
        return str(uuid.UUID(str(raw).strip()))
    except (ValueError, AttributeError):
        return None


def _as_int(raw: Any) -> Optional[int]:
    f = _as_float(raw)
    if f is None:
        return None
    return int(f)


def _parse_date(raw: Any) -> Optional[date]:
    if raw is None or str(raw).strip() == "":
        return None
    if isinstance(raw, datetime):
        if raw.tzinfo is not None:
            return raw.astimezone(IST).date()
        return raw.date()
    if isinstance(raw, date):
        return raw
    s = str(raw).strip()[:10]
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


_CLOCK_AMPM = re.compile(
    r"^(?P<h>\d{1,2}):(?P<m>\d{2})\s*(?P<ap>AM|PM)$",
    re.IGNORECASE,
)
_DATE_CLOCK_AMPM = re.compile(
    r"^(?P<d>\d{4}-\d{2}-\d{2})[T ](?P<clock>\d{1,2}:\d{2}\s*[AaPp][Mm])$"
)


def parse_clock_ampm(text: str) -> Optional[Tuple[int, int]]:
    """Parse ``hh:mm AM/PM`` into 24-hour ``(hour, minute)``. ``03:10 PM`` is 15:10."""
    match = _CLOCK_AMPM.match(str(text or "").strip())
    if not match:
        return None
    hour = int(match.group("h"))
    minute = int(match.group("m"))
    if hour < 1 or hour > 12 or minute > 59:
        return None
    if match.group("ap").upper() == "AM":
        hour24 = 0 if hour == 12 else hour
    else:
        hour24 = 12 if hour == 12 else hour + 12
    return hour24, minute


def _parse_dt(raw: Any) -> Optional[datetime]:
    if raw is None or str(raw).strip() == "":
        return None
    if isinstance(raw, datetime):
        if raw.tzinfo is None:
            return IST.localize(raw)
        return raw.astimezone(IST)
    s = str(raw).strip().replace("Z", "+00:00")
    ampm = _DATE_CLOCK_AMPM.match(s)
    if ampm:
        clock = parse_clock_ampm(ampm.group("clock"))
        day = _parse_date(ampm.group("d"))
        if clock is None or day is None:
            return None
        return IST.localize(datetime(day.year, day.month, day.day, clock[0], clock[1]))
    try:
        if "T" not in s and " " in s:
            s = s.replace(" ", "T", 1)
        dt = datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return IST.localize(dt)
    return dt.astimezone(IST)


def _iso_dt(raw: Any) -> Optional[str]:
    dt = _parse_dt(raw)
    if dt is None:
        return None
    return dt.isoformat()


def _next_month(year: int, month: int) -> Tuple[int, int]:
    if month == 12:
        return year + 1, 1
    return year, month + 1


def last_weekday_of_month(year: int, month: int, weekday: int) -> date:
    """Last occurrence of weekday (Mon=0) in the calendar month."""
    last_day = calendar.monthrange(year, month)[1]
    cursor = date(year, month, last_day)
    while cursor.weekday() != weekday:
        cursor -= timedelta(days=1)
    return cursor


def _holiday_set(year: int) -> set:
    return set(NSE_KNOWN_HOLIDAYS.get(year) or [])


def _shift_off_nse_holiday(expiry: date) -> date:
    """Same previous-session walk as UpstoxService.get_monthly_expiry, offline.

    Uses NSE_KNOWN_HOLIDAYS (the helper's fallback list) plus weekends so tests
    do not call the holiday API.
    """
    for _ in range(10):
        if expiry.weekday() < 5 and expiry.isoformat() not in _holiday_set(expiry.year):
            return expiry
        expiry -= timedelta(days=1)
    return expiry


def is_mcx_instrument(instrument: str) -> bool:
    return str(instrument or "").strip().upper() in set(mcx_underlyings())


def next_monthly_option_expiry(entry: date, instrument: str) -> date:
    """Next monthly option expiry on or after ``entry``.

    NSE index/stock and SENSEX: last Tuesday of the month, shifted to the
    previous session when that Tuesday is in ``NSE_KNOWN_HOLIDAYS`` (same rule
    as ``UpstoxService.get_monthly_expiry``). The month itself is NOT chosen
    with that helper's day<=18 cutoff. If ``entry`` is after this month's
    expiry, the next month is used.

    SENSEX has no separate expiry helper in the repo, so it follows the same
    last-Tuesday rule.

    MCX: no monthly option calendar exists in the repo. This calendar fallback
    is last Thursday, same roll-forward rule. The API default prefers the
    soonest listed master expiry with at least 40 DTE, then steps this
    fallback the same way (see ``suggested_expiry``).
    """
    if not isinstance(entry, date):
        raise MultiLegValidationError("entry date is required")
    sym = str(instrument or "").strip().upper()
    weekday = _MCX_EXPIRY_WEEKDAY if is_mcx_instrument(sym) else _NSE_EXPIRY_WEEKDAY
    adjust = weekday == _NSE_EXPIRY_WEEKDAY
    expiry = last_weekday_of_month(entry.year, entry.month, weekday)
    if adjust:
        expiry = _shift_off_nse_holiday(expiry)
    if entry > expiry:
        year, month = _next_month(entry.year, entry.month)
        expiry = last_weekday_of_month(year, month, weekday)
        if adjust:
            expiry = _shift_off_nse_holiday(expiry)
    return expiry


def mcx_underlyings() -> List[str]:
    """Desk + Upstox commodity names already enumerated in the repo."""
    from backend.services.commodities_div.mapping import (
        ALLOWED_UNDERLYINGS,
        UPSTOX_RESOLVE_ALIASES,
    )
    from backend.services.tarang.adapters.upstox_mcx import _ALL_ENERGY

    names = set(ALLOWED_UNDERLYINGS)
    names.update(_ALL_ENERGY)
    for aliases in UPSTOX_RESOLVE_ALIASES.values():
        names.update(str(a).strip().upper() for a in aliases if a)
    return sorted(n for n in names if n)


def underlying_candidates(instrument: str) -> List[str]:
    from backend.services.commodities_div.mapping import UPSTOX_RESOLVE_ALIASES

    sym = str(instrument or "").strip().upper()
    if not sym:
        return []
    out: List[str] = [sym]
    out.extend(str(a).strip().upper() for a in UPSTOX_RESOLVE_ALIASES.get(sym, []))
    for canon, aliases in UPSTOX_RESOLVE_ALIASES.items():
        alias_u = [str(a).strip().upper() for a in aliases]
        if sym == canon or sym in alias_u:
            out.append(canon)
            out.extend(alias_u)
    seen = set()
    uniq: List[str] = []
    for name in out:
        if name and name not in seen:
            seen.add(name)
            uniq.append(name)
    return uniq


def segment_prefix(instrument: str) -> str:
    sym = str(instrument or "").strip().upper()
    if is_mcx_instrument(sym):
        return "MCX_FO"
    if sym in _BSE_INDEXES:
        return "BSE_FO"
    return "NSE_FO"


def constructed_option_key(
    instrument: str,
    expiry: date,
    strike: float,
    option_type: str,
) -> str:
    """Encoded Upstox option key. Numeric master tokens are preferred when present."""
    sym = str(instrument or "").strip().upper()
    right = str(option_type or "").strip().upper()
    strike_i = int(round(float(strike)))
    month = expiry.strftime("%b").upper()
    year = expiry.strftime("%y")
    return f"{segment_prefix(sym)}|{sym}{year}{month}{strike_i}{right}"


# Journal expiry can sit one session off a holiday-shifted listed contract
# (last Tuesday vs previous Monday). Nearby matching stays inside this window.
_NEARBY_EXPIRY_DAYS = 3


def instrument_key_is_numeric_token(raw: Any) -> bool:
    suffix = str(raw or "").strip().replace(":", "|").split("|")[-1]
    return bool(suffix) and suffix.isdigit()


def _encoded_option_key(raw_key: Any) -> bool:
    suffix = str(raw_key or "").strip().replace(":", "|").split("|")[-1].replace(" ", "").upper()
    return suffix.endswith("CE") or suffix.endswith("PE")


def _build_encoded_quote_map(index: Dict[str, List[Dict[str, Any]]]) -> Dict[str, str]:
    """constructed encoded key → unique numeric master token."""
    from backend.services.stock_option_signals import expiry_date_from_instrument

    monthly: Dict[str, List[str]] = {}
    any_match: Dict[str, List[str]] = {}
    for und, rows in (index or {}).items():
        for row in rows or []:
            exp = expiry_date_from_instrument(row)
            strike = _as_float(row.get("strike_price") if row.get("strike_price") is not None else row.get("strike"))
            right = str(row.get("instrument_type") or "").strip().upper()
            ik = str(row.get("instrument_key") or "").strip()
            if exp is None or strike is None or right not in OPTION_TYPES or not ik:
                continue
            built = constructed_option_key(und, exp, strike, right).replace(":", "|").upper()
            bucket = any_match.setdefault(built, [])
            if ik not in bucket:
                bucket.append(ik)
            if not row.get("weekly"):
                month_bucket = monthly.setdefault(built, [])
                if ik not in month_bucket:
                    month_bucket.append(ik)
    out: Dict[str, str] = {}
    for built, matches in any_match.items():
        month_hits = monthly.get(built) or []
        if len(month_hits) == 1:
            out[built] = month_hits[0]
        elif len(matches) == 1:
            out[built] = matches[0]
    return out


def _encoded_quote_map() -> Dict[str, str]:
    index = _option_index() or {}
    index_id = id(index)
    with _MASTER_LOCK:
        if _ENCODED_QUOTE_MAP.get("index_id") == index_id and _ENCODED_QUOTE_MAP.get("map") is not None:
            return _ENCODED_QUOTE_MAP["map"]
    built = _build_encoded_quote_map(index)
    with _MASTER_LOCK:
        _ENCODED_QUOTE_MAP["index_id"] = index_id
        _ENCODED_QUOTE_MAP["map"] = built
    return built


def master_key_for_quote(raw_key: Any) -> str:
    """Map an encoded option key onto the unique monthly master token.

    Upstox quotes accept numeric tokens such as NSE_FO|60322. Encoded keys
    such as NSE_FO|NIFTY27JAN26000CE are ignored unless that same batch also
    requested the numeric token. Weeklies share the year-month encoding, so
    the monthly (non-weekly) row is used only when it is unique.

    Index, future, and other non-option keys are returned unchanged. Scanning
    the full option master for those keys used to stall /quotes for seconds.
    """
    key = str(raw_key or "").strip()
    if not key or instrument_key_is_numeric_token(key):
        return key
    if not _encoded_option_key(key):
        return key
    want = key.replace(":", "|").replace(" ", "").upper()
    mapped = _encoded_quote_map().get(want)
    return mapped or key


def quote_instrument_key(
    instrument: Any,
    strike: Any,
    option_type: Any,
    expiry: Any,
    stored_key: Any = None,
) -> Optional[str]:
    """Numeric master token for live marks. Falls back to the stored key."""
    stored = str(stored_key or "").strip() or None
    if stored and instrument_key_is_numeric_token(stored):
        return stored
    exp = expiry if isinstance(expiry, date) and not isinstance(expiry, datetime) else _parse_date(expiry)
    if instrument and strike is not None and option_type and exp is not None:
        try:
            resolved = resolve_option_contract(str(instrument), strike, str(option_type), exp)
            key = str(resolved.get("instrument_key") or "").strip()
            if key:
                return key
        except MultiLegValidationError:
            pass
    if stored:
        mapped = master_key_for_quote(stored)
        return mapped or stored
    return stored


def _option_index() -> Dict[str, List[Dict[str, Any]]]:
    """underlying → CE/PE rows from the Upstox complete master. Cached 10 minutes."""
    now = time.monotonic()
    with _MASTER_LOCK:
        if _MASTER_CACHE["rows_by_und"] and (now - float(_MASTER_CACHE["loaded_at"])) < _MASTER_TTL:
            return _MASTER_CACHE["rows_by_und"]
    try:
        from backend.services.divtest.instruments import ensure_instrument_master
        from backend.services.stock_option_signals import expiry_date_from_instrument

        rows = ensure_instrument_master()
    except Exception as exc:
        logger.info("multi_leg option master unavailable: %s", exc)
        return {}
    out: Dict[str, List[Dict[str, Any]]] = {}
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        kind = str(row.get("instrument_type") or "").strip().upper()
        if kind not in OPTION_TYPES:
            continue
        und = str(row.get("underlying_symbol") or "").strip().upper()
        if not und:
            continue
        if expiry_date_from_instrument(row) is None:
            continue
        out.setdefault(und, []).append(row)
    built_map = _build_encoded_quote_map(out)
    with _MASTER_LOCK:
        _MASTER_CACHE["rows_by_und"] = out
        _MASTER_CACHE["loaded_at"] = time.monotonic()
        _ENCODED_QUOTE_MAP["index_id"] = id(out)
        _ENCODED_QUOTE_MAP["map"] = built_map
    return out


def _rows_for_instrument(instrument: str) -> List[Dict[str, Any]]:
    index = _option_index()
    rows: List[Dict[str, Any]] = []
    seen = set()
    for name in underlying_candidates(instrument):
        for row in index.get(name, []):
            ik = str(row.get("instrument_key") or "")
            if ik in seen:
                continue
            seen.add(ik)
            rows.append(row)
    return rows


def listed_option_expiries(instrument: str, on_or_after: Optional[date] = None) -> List[date]:
    from backend.services.stock_option_signals import expiry_date_from_instrument

    dates = set()
    for row in _rows_for_instrument(instrument):
        exp = expiry_date_from_instrument(row)
        if exp is None:
            continue
        if on_or_after is not None and exp < on_or_after:
            continue
        dates.add(exp)
    return sorted(dates)


def _monthly_expiry_at_least(entry: date, instrument: str, as_of: date, min_dte: int) -> date:
    """Nearest monthly expiry with DTE of at least ``min_dte``.

    Starts at ``next_monthly_option_expiry`` and steps one month at a time by
    calling that helper the day after the previous expiry. Stops at the first
    month that qualifies (not the farthest).
    """
    expiry = next_monthly_option_expiry(entry, instrument)
    for _ in range(36):
        dte = dte_days(expiry, as_of)
        if dte is not None and dte >= min_dte:
            return expiry
        nxt = next_monthly_option_expiry(expiry + timedelta(days=1), instrument)
        if nxt <= expiry:
            break
        expiry = nxt
    return expiry


def suggested_expiry(entry: date, instrument: str, *, as_of: Optional[date] = None) -> date:
    """Nearest expiry with at least 40 days to expiry.

    DTE is the expiry date minus ``as_of`` (today in IST when omitted). The
    nearest qualifying month or listed date is used.

    NSE index, stock, and SENSEX names use the last-Tuesday monthly rule. If
    that month is under 40 DTE, the next month is tried, then the one after,
    until DTE is at least 40.

    MCX and crypto (Bitcoin / Ethereum via Delta India) walk upcoming listed
    option expiries and take the soonest with DTE of at least 40. If none that
    far exist, MCX steps the last-Thursday monthly fallback; crypto falls back
    to the farthest listed expiry on or after entry (else today + 40).
    """
    if not isinstance(entry, date):
        raise MultiLegValidationError("entry date is required")
    today = as_of if isinstance(as_of, date) and not isinstance(as_of, datetime) else datetime.now(IST).date()
    if is_crypto_instrument(instrument):
        floor = entry if entry > today else today
        try:
            listed = listed_crypto_expiries(instrument, on_or_after=floor)
        except Exception:
            logger.info("multi_leg crypto expiry lookup failed for %s", instrument)
            listed = []
        for exp in listed:
            dte = dte_days(exp, today)
            if dte is not None and dte >= MIN_SUGGESTED_DTE:
                return exp
        if listed:
            return listed[-1]
        return today + timedelta(days=MIN_SUGGESTED_DTE)
    if is_mcx_instrument(instrument):
        floor = entry if entry > today else today
        try:
            listed = listed_option_expiries(instrument, on_or_after=floor)
        except Exception:
            logger.info("multi_leg MCX expiry master lookup failed for %s", instrument)
            listed = []
        for exp in listed:
            dte = dte_days(exp, today)
            if dte is not None and dte >= MIN_SUGGESTED_DTE:
                return exp
        return _monthly_expiry_at_least(entry, instrument, today, MIN_SUGGESTED_DTE)
    return _monthly_expiry_at_least(entry, instrument, today, MIN_SUGGESTED_DTE)


def resolve_option_contract(
    instrument: str,
    strike: Any,
    option_type: str,
    expiry: date,
) -> Dict[str, Any]:
    """instrument_key + lot_size from the instrument master for one leg."""
    from backend.services.stock_option_signals import expiry_date_from_instrument

    sym = str(instrument or "").strip().upper()
    right = str(option_type or "").strip().upper()
    strike_f = _as_float(strike)
    exp = expiry if isinstance(expiry, date) and not isinstance(expiry, datetime) else _parse_date(expiry)
    if not sym or right not in OPTION_TYPES or strike_f is None or exp is None:
        raise MultiLegValidationError("leg needs instrument, strike, CE/PE, and expiry")
    if is_crypto_instrument(sym):
        try:
            return resolve_crypto_option_contract(sym, strike_f, right, exp)
        except ValueError as exc:
            raise MultiLegValidationError(str(exc)) from exc
    want_prefix = segment_prefix(sym)
    lot_fallback: Optional[int] = None

    def _collect(nearby: bool) -> List[Dict[str, Any]]:
        found: List[Dict[str, Any]] = []
        nonlocal lot_fallback
        for row in _rows_for_instrument(sym):
            kind = str(row.get("instrument_type") or "").strip().upper()
            lot = _as_int(row.get("lot_size") or row.get("lotSize"))
            if kind == right and lot and lot > 0 and lot_fallback is None:
                lot_fallback = lot
            st = _as_float(row.get("strike_price") if row.get("strike_price") is not None else row.get("strike"))
            if kind != right or st is None or abs(st - strike_f) > 1e-4:
                continue
            row_exp = expiry_date_from_instrument(row)
            if row_exp is None:
                continue
            dist = abs((row_exp - exp).days)
            if nearby:
                if dist == 0 or dist > _NEARBY_EXPIRY_DAYS:
                    continue
            elif row_exp != exp:
                continue
            ik = str(row.get("instrument_key") or "").strip()
            if not ik:
                continue
            seg = str(row.get("segment") or "").upper()
            prefer = 0 if want_prefix.split("_")[0] in seg or want_prefix in seg else 1
            weekly_rank = 1 if row.get("weekly") else 0
            found.append({
                "instrument_key": ik,
                "lot_size": lot,
                "prefer": prefer,
                "dist": dist,
                "weekly_rank": weekly_rank,
                "expiry": row_exp,
            })
        return found

    matches = _collect(False)
    resolved_from = "instrument_master"
    if not matches:
        nearby = _collect(True)
        if nearby:
            nearby.sort(key=lambda r: (r["dist"], r["weekly_rank"], r["prefer"], 0 if r["lot_size"] else 1))
            best_near = nearby[0]
            tied = [
                item for item in nearby
                if item["dist"] == best_near["dist"]
                and item["weekly_rank"] == best_near["weekly_rank"]
                and item["instrument_key"] != best_near["instrument_key"]
            ]
            if not tied:
                matches = [best_near]
                resolved_from = "instrument_master_nearby"
    if matches:
        matches.sort(key=lambda r: (r["prefer"], 0 if r["lot_size"] else 1))
        best = matches[0]
        lot = best["lot_size"] or lot_fallback
        if not lot or lot <= 0:
            raise MultiLegValidationError(
                f"lot size missing in instrument master for {sym} {strike_f:g} {right} {exp.isoformat()}"
            )
        listed_exp = best.get("expiry") or exp
        return {
            "instrument": sym,
            "strike": strike_f,
            "option_type": right,
            "expiry": listed_exp,
            "instrument_key": best["instrument_key"],
            "lot_size": int(lot),
            "resolved_from": resolved_from,
        }
    key = constructed_option_key(sym, exp, strike_f, right)
    if not lot_fallback or lot_fallback <= 0:
        raise MultiLegValidationError(
            f"could not resolve lot size for {sym} {strike_f:g} {right} {exp.isoformat()}"
        )
    return {
        "instrument": sym,
        "strike": strike_f,
        "option_type": right,
        "expiry": exp,
        "instrument_key": key,
        "lot_size": int(lot_fallback),
        "resolved_from": "constructed_key",
    }


def _is_future_master_row(row: Dict[str, Any]) -> bool:
    """Listed future from the Upstox master. Weekly and option rows are excluded."""
    if not isinstance(row, dict) or row.get("weekly"):
        return False
    kind = str(row.get("instrument_type") or "").strip().upper()
    seg = str(row.get("segment") or "").strip().upper()
    if "FUT" not in kind:
        return False
    if not any(token in seg for token in ("FO", "MCX", "NFO", "CDS")):
        return False
    return bool(str(row.get("instrument_key") or "").strip())


def _future_underlying_token(row: Dict[str, Any]) -> str:
    """Exact underlying used to match a future. Never a prefix of a longer name."""
    und = str(row.get("underlying_symbol") or row.get("asset_symbol") or "").strip().upper()
    if und:
        return und
    name = str(row.get("name") or "").strip().upper()
    if name and " " not in name:
        return name
    letters = []
    for ch in str(row.get("trading_symbol") or "").strip().upper():
        if ch.isalpha():
            letters.append(ch)
        else:
            break
    return "".join(letters)


def _future_contracts_from_rows(rows: Sequence[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
    from backend.services.stock_option_signals import expiry_date_from_instrument

    out: Dict[str, List[Dict[str, Any]]] = {}
    for row in rows or []:
        if not _is_future_master_row(row):
            continue
        exp = expiry_date_from_instrument(row)
        token = _future_underlying_token(row)
        if exp is None or not token:
            continue
        out.setdefault(token, []).append(
            {
                "instrument_key": str(row.get("instrument_key") or "").strip(),
                "segment": str(row.get("segment") or "").upper(),
                "expiry_date": exp,
            }
        )
    return out


def _future_index() -> Dict[str, List[Dict[str, Any]]]:
    """underlying → futures from the same Upstox complete master as option keys."""
    now = time.monotonic()
    with _MASTER_LOCK:
        cached = _MASTER_CACHE.get("futures_by_und")
        if cached and (now - float(_MASTER_CACHE.get("futures_loaded_at") or 0)) < _MASTER_TTL:
            return cached
    try:
        from backend.services.divtest.instruments import ensure_instrument_master

        rows = ensure_instrument_master()
    except Exception as exc:
        logger.info("multi_leg future master unavailable: %s", exc)
        return {}
    out = _future_contracts_from_rows(rows)
    with _MASTER_LOCK:
        _MASTER_CACHE["futures_by_und"] = out
        _MASTER_CACHE["futures_loaded_at"] = time.monotonic()
    return out


def resolve_future_instrument_key(
    instrument: str,
    expiry: Any,
    rows: Optional[Sequence[Dict[str, Any]]] = None,
) -> Optional[str]:
    """Future key for the trade's expiry date, otherwise the same contract month.

    A NIFTY trade expiring 2026-10-27 uses the NIFTY future whose expiry falls
    in October 2026 (exact date when one is listed). Option keys are never
    returned. None means the collapsed row should show a dash, not an option LTP.
    Crypto underlyings have no Upstox future; spot comes from Delta separately.
    """
    if is_crypto_instrument(instrument):
        return None
    exp = expiry if isinstance(expiry, date) and not isinstance(expiry, datetime) else _parse_date(expiry)
    names = underlying_candidates(instrument)
    if not names or exp is None:
        return None
    index = _future_contracts_from_rows(rows) if rows is not None else _future_index()
    pool: List[Dict[str, Any]] = []
    seen = set()
    for name in names:
        for fut in index.get(name, []):
            ik = str(fut.get("instrument_key") or "")
            if not ik or ik in seen:
                continue
            seen.add(ik)
            pool.append(fut)
    exact = [fut for fut in pool if fut.get("expiry_date") == exp]
    month = [
        fut
        for fut in pool
        if fut.get("expiry_date")
        and fut["expiry_date"].year == exp.year
        and fut["expiry_date"].month == exp.month
    ]
    chosen_from = exact or month
    if not chosen_from:
        return None
    want = segment_prefix(names[0])

    def rank(fut: Dict[str, Any]) -> Tuple[int, int, str]:
        seg = str(fut.get("segment") or "")
        prefer = 0 if want in seg or want.split("_")[0] in seg else 1
        fut_exp = fut.get("expiry_date") or exp
        return (prefer, abs((fut_exp - exp).days), str(fut.get("instrument_key") or ""))

    return str(sorted(chosen_from, key=rank)[0]["instrument_key"])


def _upstox():
    from backend.config import settings
    from backend.services.upstox_service import UpstoxService

    ux = UpstoxService(settings.UPSTOX_API_KEY, settings.UPSTOX_API_SECRET)
    try:
        ux.reload_token_from_storage()
    except Exception:
        logger.info("multi_leg upstox token reload failed")
    return ux


def _fetch_upstox_deltas(keys: Sequence[str]) -> Dict[str, Optional[float]]:
    """Upstox v3 option-greek. Missing delta stays None (no second model)."""
    from urllib.parse import quote

    from backend.services.tarang.adapters.upstox_mcx import GREEK_URL
    from backend.services.upstox_service import match_upstox_batch_quote

    clean = [k for k in keys if (k or "").strip()]
    out: Dict[str, Optional[float]] = {k: None for k in clean}
    if not clean:
        return out
    try:
        ux = _upstox()
    except Exception as exc:
        logger.info("multi_leg greeks: upstox client unavailable: %s", exc)
        return out
    for i in range(0, len(clean), 50):
        chunk = clean[i : i + 50]
        url = f"{GREEK_URL}?instrument_key={quote(','.join(chunk), safe=',')}"
        try:
            data = ux.make_api_request(url, method="GET", timeout=20, max_retries=1)
        except Exception as exc:
            logger.info("multi_leg option-greek request failed: %s", exc)
            continue
        raw = (data or {}).get("data") if isinstance(data, dict) else None
        if not isinstance(raw, dict):
            continue
        for ik in chunk:
            gd = match_upstox_batch_quote(raw, ik)
            if not isinstance(gd, dict) or gd.get("delta") is None:
                continue
            try:
                out[ik] = float(gd["delta"])
            except (TypeError, ValueError):
                out[ik] = None
    return out


def _ws_ltp(key: str) -> Optional[float]:
    """Fresh websocket LTP when the shared Upstox feed already has this key."""
    token = str(key or "").strip()
    if not token:
        return None
    try:
        from backend.services.upstox_market_feed import get_ws_quote_for_instrument
    except Exception:
        return None
    for candidate in (token, token.replace("|", ":"), token.replace(":", "|")):
        try:
            row = get_ws_quote_for_instrument(candidate)
        except Exception:
            row = None
        if not isinstance(row, dict):
            continue
        try:
            px = float(row.get("ltp"))
        except (TypeError, ValueError):
            continue
        if px > 0:
            return px
    return None


def _fetch_ltps(keys: Sequence[str]) -> Dict[str, Optional[float]]:
    clean = [k for k in keys if (k or "").strip()]
    out: Dict[str, Optional[float]] = {k: None for k in clean}
    if not clean:
        return out
    upstox_keys, delta_keys = split_upstox_and_delta_keys(clean)
    if upstox_keys:
        canon = {ik: master_key_for_quote(ik) or ik for ik in upstox_keys}
        missing: List[str] = []
        for ik in upstox_keys:
            mapped = canon.get(ik) or ik
            px = _ws_ltp(mapped) or _ws_ltp(ik)
            if px is not None:
                out[ik] = px
            else:
                missing.append(ik)
        request_keys = list(dict.fromkeys((canon.get(ik) or ik) for ik in missing))
        batch: Dict[str, Any] = {}
        if request_keys:
            try:
                ux = _upstox()
                batch = ux.get_market_quotes_batch_by_keys(request_keys) or {}
            except Exception as exc:
                logger.info("multi_leg quote batch failed: %s", exc)
                batch = {}
        for ik in missing:
            mapped = canon.get(ik) or ik
            px = batch.get(mapped)
            if px is None:
                px = batch.get(ik)
            if px is None:
                px = batch.get(mapped.replace("|", ":")) or batch.get(mapped.replace(":", "|"))
            if px is None:
                px = batch.get(ik.replace("|", ":")) or batch.get(ik.replace(":", "|"))
            try:
                val = float(px) if px is not None else None
            except (TypeError, ValueError):
                val = None
            if val is not None and val > 0:
                out[ik] = val
    if delta_keys:
        try:
            marks = fetch_crypto_ltps(delta_keys)
        except Exception as exc:
            logger.info("multi_leg delta quote batch failed: %s", exc)
            marks = {}
        for ik in delta_keys:
            val = marks.get(ik)
            if val is not None and val > 0:
                out[ik] = val
    return out


def _fetch_deltas(keys: Sequence[str]) -> Dict[str, Optional[float]]:
    clean = [k for k in keys if (k or "").strip()]
    out: Dict[str, Optional[float]] = {k: None for k in clean}
    if not clean:
        return out
    upstox_keys, delta_keys = split_upstox_and_delta_keys(clean)
    if upstox_keys:
        canon = {ik: master_key_for_quote(ik) or ik for ik in upstox_keys}
        fetched = _fetch_upstox_deltas(list(dict.fromkeys(canon.values())))
        for ik in upstox_keys:
            val = fetched.get(canon[ik])
            if val is None:
                val = fetched.get(ik)
            out[ik] = val
    if delta_keys:
        try:
            out.update(fetch_crypto_deltas(delta_keys))
        except Exception as exc:
            logger.info("multi_leg delta greek batch failed: %s", exc)
    return out


def underlying_spot_ltps(instruments: Iterable[str]) -> Dict[str, Optional[float]]:
    """Index / crypto spot LTP for adjustment and payoff.

    NIFTY, BANKNIFTY, and SENSEX use Upstox. BITCOIN / ETHEREUM use Delta India
    public tickers. Other underlyings stay None.
    """
    from backend.services.upstox_service import UpstoxService

    key_by_name = {
        "NIFTY": UpstoxService.NIFTY50_KEY,
        "BANKNIFTY": UpstoxService.BANKNIFTY_KEY,
        "SENSEX": "BSE_INDEX|SENSEX",
        VIX_SPOT_NAME: INDIA_VIX_KEY,
    }
    wanted: List[str] = []
    crypto_wanted: List[str] = []
    for name in instruments:
        token = str(name or "").strip().upper()
        if not token or token in wanted or token in crypto_wanted:
            continue
        if is_crypto_instrument(token):
            crypto_wanted.append(token)
        else:
            wanted.append(token)
    keys = [key_by_name[name] for name in wanted if name in key_by_name]
    quotes = _fetch_ltps(keys) if keys else {}
    out: Dict[str, Optional[float]] = {}
    for name in wanted:
        ik = key_by_name.get(name)
        out[name] = quotes.get(ik) if ik else None
    if crypto_wanted:
        try:
            out.update(crypto_spot_ltps(crypto_wanted))
        except Exception:
            logger.info("multi_leg crypto spot quote failed", exc_info=True)
            for name in crypto_wanted:
                out.setdefault(name, None)
    return out


def annotate_adjustment_alerts(
    trades: List[Dict[str, Any]],
    spots: Optional[Dict[str, Optional[float]]] = None,
    *,
    today: Optional[date] = None,
    now: Optional[datetime] = None,
    persist: bool = True,
) -> List[Dict[str, Any]]:
    """Attach spot LTP, straddle LTP ratio, and adjustment flags.

    Adjustment / exit-adjustment UI flags, banners, sounds, and ticker lines
    fire when the condition first becomes true and stay active for 24 hours
    from that timestamp (web and ticker share this gate). Timestamps are
    cleared when the condition clears so a later re-trigger is a new generation.
    """
    need: List[str] = []
    for trade in trades or []:
        if not _trade_needs_spot(trade):
            continue
        name = str(trade.get("instrument") or "").strip().upper()
        if name and name not in need:
            need.append(name)
        # Safe Calendar shows live India VIX; it rides the same spot quote batch.
        if is_safe_calendar(trade) and VIX_SPOT_NAME not in need:
            need.append(VIX_SPOT_NAME)
    fetched = spots
    if fetched is None and need:
        try:
            fetched = underlying_spot_ltps(need)
        except Exception:
            logger.info("multi_leg underlying spot quote failed", exc_info=True)
            fetched = {}
    fetched = fetched or {}
    clock = now
    if clock is None and today is not None:
        clock = IST.localize(datetime(today.year, today.month, today.day, 12, 0, 0))
    clock = ist_now(clock)
    trigger_updates: List[Tuple[str, Optional[datetime], Optional[datetime]]] = []
    for trade in trades or []:
        active = str(trade.get("status") or "ACTIVE").strip().upper() == "ACTIVE"
        name = str(trade.get("instrument") or "").strip().upper()
        spot = _as_float(fetched.get(name)) if active else None
        legs = trade.get("legs") or []
        kind = _normalize_trade_type(trade.get("trade_type"))
        ratio_trade = uses_ltp_ratio(kind)
        ratio = straddle_ltp_ratio(legs) if ratio_trade else None
        ce_leg = straddle_ratio_leg(legs, "CE") if ratio_trade else None
        pe_leg = straddle_ratio_leg(legs, "PE") if ratio_trade else None
        trade["ltp_ratio"] = ratio
        trade["ltp_ratio_ce_leg_id"] = str(ce_leg["id"]) if ce_leg and ce_leg.get("id") else None
        trade["ltp_ratio_pe_leg_id"] = str(pe_leg["id"]) if pe_leg and pe_leg.get("id") else None
        if ratio_trade:
            raw_adj = bool(active and straddle_adjustment_due(legs))
        elif is_safe_calendar(trade):
            # Green zone is hidden for Safe Calendar; its exit alerts come from VIX and expiry.
            raw_adj = False
        else:
            raw_adj = bool(
                active
                and green_zone_adjustment(spot, trade.get("green_zone_ce"), trade.get("green_zone_pe"))
            )
        # Exit-adjustment compares Adj legs with the Main CE/PE strikes of one
        # expiry (straddle / iron geometry). Calendar Mains are not that pair.
        raw_exit = bool(
            active
            and not is_multi_expiry_type(kind)
            and exit_adjustment_due(spot, legs)
        )
        show_adj, adj_at, adj_dirty = scope_alert_to_first_trigger_window(
            raw_adj,
            trade.get("adj_alert_first_triggered_at"),
            first_date=trade.get("adj_alert_first_date"),
            now=clock,
        )
        show_exit, exit_at, exit_dirty = scope_alert_to_first_trigger_window(
            raw_exit,
            trade.get("exit_adj_alert_first_triggered_at"),
            first_date=trade.get("exit_adj_alert_first_date"),
            now=clock,
        )
        trade["adj_alert_first_triggered_at"] = _iso_dt(adj_at)
        trade["exit_adj_alert_first_triggered_at"] = _iso_dt(exit_at)
        trade["adj_alert_first_date"] = (
            adj_at.astimezone(IST).date().isoformat() if adj_at is not None else None
        )
        trade["exit_adj_alert_first_date"] = (
            exit_at.astimezone(IST).date().isoformat() if exit_at is not None else None
        )
        if adj_dirty or exit_dirty:
            tid = str(trade.get("id") or "").strip()
            if tid:
                trigger_updates.append((tid, adj_at, exit_at))
        if ratio_trade:
            label = "Short Strangle" if kind == "SHORT_STRANGLE" else "Straddle"
            trade["adjustment_message"] = f"Adjustment on {label}" if show_adj else ""
            trade["adjustment_ticker_text"] = "Adjustment" if show_adj else ""
        else:
            trade["adjustment_message"] = (
                adjustment_alert_text(trade.get("trade_type"), trade.get("instrument"))
                if show_adj
                else ""
            )
            trade["adjustment_ticker_text"] = trade["adjustment_message"]
        trade["spot_ltp"] = spot
        trade["adjustment_alert"] = show_adj
        trade["exit_adjustment_alert"] = show_exit
        trade["exit_adjustment_message"] = (
            adjustment_alert_text(trade.get("trade_type"), trade.get("instrument"), exit=True)
            if show_exit
            else ""
        )
    if any(is_safe_calendar(t) for t in trades or []):
        try:
            from backend.services.multi_leg_safe_calendar import annotate as annotate_safe_calendar

            annotate_safe_calendar(trades, _as_float(fetched.get(VIX_SPOT_NAME)), clock)
        except Exception:
            logger.info("safe calendar annotate failed", exc_info=True)
    if persist and trigger_updates:
        _persist_alert_first_triggers(trigger_updates)
    return trades


def get_quote(
    instrument: str,
    strike: Any,
    option_type: str,
    expiry: Any,
    *,
    instrument_key: Optional[str] = None,
    lot_size: Optional[int] = None,
) -> Dict[str, Any]:
    """Live LTP + delta for one option via the existing Upstox quote and greek pipeline."""
    exp = _parse_date(expiry)
    resolved_from = "stored"
    key = (instrument_key or "").strip() or None
    lot = _as_int(lot_size)
    err = None
    if not key or not lot or (key and not instrument_key_is_numeric_token(key)):
        try:
            resolved = resolve_option_contract(instrument, strike, option_type, exp)
            key = resolved["instrument_key"] or key
            lot = lot or resolved["lot_size"]
            resolved_from = resolved["resolved_from"]
        except MultiLegValidationError as exc:
            err = str(exc)
            if key:
                key = master_key_for_quote(key) or key
    ltp = None
    delta = None
    if key:
        ltp = _fetch_ltps([key]).get(key)
        delta = _fetch_deltas([key]).get(key)
    return {
        "instrument": str(instrument or "").strip().upper(),
        "strike": _as_float(strike),
        "option_type": str(option_type or "").strip().upper(),
        "expiry": exp.isoformat() if exp else None,
        "instrument_key": key,
        "lot_size": lot,
        "ltp": ltp,
        "delta": delta,
        "resolved_from": resolved_from,
        "error": err,
    }


def next_trade_number(current_max: Optional[int]) -> int:
    """Next stable Trade No. Existing numbers stay put; delete does not reuse a gap."""
    if current_max is None:
        return 1
    return int(current_max) + 1


def assign_missing_trade_numbers(rows: Sequence[Dict[str, Any]]) -> Dict[str, int]:
    """Keep stored numbers. Rows without one get the next integers by created_at.

    Oldest created_at is numbered first. A later delete does not renumber the rest.
    """
    def sort_key(row: Dict[str, Any]) -> Tuple[str, str]:
        raw = row.get("created_at")
        stamp = raw.isoformat() if isinstance(raw, datetime) else str(raw or "")
        return stamp, str(row.get("id") or "")

    kept: Dict[str, int] = {}
    highest = 0
    missing: List[Dict[str, Any]] = []
    for row in rows or []:
        tid = str(row.get("id") or "")
        if not tid:
            continue
        current = _as_int(row.get("trade_no"))
        if current is None:
            missing.append(row)
            continue
        kept[tid] = current
        if current > highest:
            highest = current
    assigned = dict(kept)
    cursor = highest
    for row in sorted(missing, key=sort_key):
        cursor = next_trade_number(cursor if cursor else None)
        assigned[str(row.get("id"))] = cursor
    return assigned


def allocate_trade_no(conn) -> int:
    """Lock, then take max(trade_no)+1. Call inside the insert transaction."""
    conn.execute(text("SELECT pg_advisory_xact_lock(845221937)"))
    row = conn.execute(text("SELECT MAX(trade_no) AS n FROM multi_leg_trades")).fetchone()
    current = int(row[0]) if row and row[0] is not None else None
    return next_trade_number(current)


def dte_days(expiry: Any, as_of: Optional[date] = None) -> Optional[int]:
    exp = _parse_date(expiry)
    if exp is None:
        return None
    base = as_of or datetime.now(IST).date()
    return (exp - base).days


def _ensure_upstox_sync_schema(conn) -> None:
    """Additive columns for databases created before Upstox sync.

    trade_id null = orphan leg. upstox_order_id is the dedupe key (manual legs
    stay null). trade_type also accepts UNCLASSIFIED.
    """
    conn.execute(text("ALTER TABLE multi_leg_trade_legs ALTER COLUMN trade_id DROP NOT NULL"))
    conn.execute(text(
        "ALTER TABLE multi_leg_trade_legs ADD COLUMN IF NOT EXISTS upstox_order_id TEXT"
    ))
    conn.execute(text(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS ix_multi_leg_trade_legs_upstox_order
        ON multi_leg_trade_legs (upstox_order_id)
        WHERE upstox_order_id IS NOT NULL
        """
    ))
    conn.execute(text(
        """
        CREATE TABLE IF NOT EXISTS multi_leg_dismissed_upstox_orders (
            upstox_order_id TEXT PRIMARY KEY,
            dismissed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        """
    ))
    names = conn.execute(text(
        """
        SELECT con.conname AS name, pg_get_constraintdef(con.oid) AS definition
        FROM pg_constraint con
        JOIN pg_class rel ON rel.oid = con.conrelid
        WHERE rel.relname = 'multi_leg_trades'
          AND con.contype = 'c'
          AND pg_get_constraintdef(con.oid) ILIKE '%trade_type%'
        """
    )).mappings().all()
    already_current = False
    for row in names:
        definition = str(row.get("definition") or "").upper()
        if "UNCLASSIFIED" in definition and "CALENDAR" in definition and "SHORT_STRANGLE" in definition:
            already_current = True
            break
    if not already_current:
        for row in names:
            name = str(row.get("name") or "")
            if not name.replace("_", "").isalnum():
                continue
            conn.execute(text(f'ALTER TABLE multi_leg_trades DROP CONSTRAINT "{name}"'))
        conn.execute(text(
            """
            ALTER TABLE multi_leg_trades
            ADD CONSTRAINT multi_leg_trades_trade_type_check
            CHECK (trade_type IN (
                'STRADDLE', 'SHORT_STRANGLE', 'IRON_FLY', 'IRON_CONDOR', 'LADDER', 'CALENDAR', 'UNCLASSIFIED'
            ))
            """
        ))


def _ensure_trade_numbers(conn) -> None:
    """Add trade_no and backfill 1..n by created_at. Stored numbers are never rewritten."""
    conn.execute(text("ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS trade_no INTEGER"))
    conn.execute(text("SELECT pg_advisory_xact_lock(845221937)"))
    rows = conn.execute(text(
        """
        SELECT CAST(id AS text) AS id, trade_no, created_at
        FROM multi_leg_trades
        """
    )).mappings().all()
    assigned = assign_missing_trade_numbers([dict(row) for row in rows])
    for row in rows:
        if _as_int(row.get("trade_no")) is not None:
            continue
        tid = str(row.get("id") or "")
        number = assigned.get(tid)
        if number is None:
            continue
        conn.execute(
            text(
                """
                UPDATE multi_leg_trades
                SET trade_no = :n
                WHERE id = CAST(:id AS uuid) AND trade_no IS NULL
                """
            ),
            {"id": tid, "n": number},
        )
    conn.execute(text(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS ix_multi_leg_trades_trade_no
        ON multi_leg_trades (trade_no)
        """
    ))
    conn.execute(text(
        "ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS max_profit NUMERIC(18, 4)"
    ))
    conn.execute(text(
        "ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS green_zone_ce NUMERIC(18, 4)"
    ))
    conn.execute(text(
        "ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS green_zone_pe NUMERIC(18, 4)"
    ))
    conn.execute(text(
        "ALTER TABLE multi_leg_trade_legs ADD COLUMN IF NOT EXISTS qualifier TEXT"
    ))
    conn.execute(text(
        "ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS adj_alert_first_date DATE"
    ))
    conn.execute(text(
        "ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS exit_adj_alert_first_date DATE"
    ))
    conn.execute(text(
        "ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS "
        "adj_alert_first_triggered_at TIMESTAMPTZ"
    ))
    conn.execute(text(
        "ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS "
        "exit_adj_alert_first_triggered_at TIMESTAMPTZ"
    ))
    conn.execute(text(
        "ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS strategy_tag TEXT"
    ))
    conn.execute(text(
        "ALTER TABLE multi_leg_trades ADD COLUMN IF NOT EXISTS "
        "is_paper BOOLEAN NOT NULL DEFAULT FALSE"
    ))


def ensure_multi_leg_tables() -> None:
    global _ENSURED
    if _ENSURED:
        return
    if not _MIGRATION.is_file():
        raise FileNotFoundError(f"migration missing: {_MIGRATION}")
    sql = _MIGRATION.read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.execute(text(sql))
        _ensure_upstox_sync_schema(conn)
        _ensure_trade_numbers(conn)
    _ENSURED = True
    logger.info("multi_leg tables ensured")


def list_instruments() -> Dict[str, Any]:
    equities: List[str] = []
    db = SessionLocal()
    try:
        rows = db.execute(
            text(
                """
                SELECT DISTINCT UPPER(TRIM(stock)) AS stock
                FROM arbitrage_master
                WHERE stock IS NOT NULL AND TRIM(stock) <> ''
                ORDER BY 1
                """
            )
        ).fetchall()
        equities = [str(r[0]).strip().upper() for r in rows if r and r[0]]
    except Exception:
        logger.exception("multi_leg instrument equity list failed")
    finally:
        db.close()
    commodities = mcx_underlyings()
    skip = set(INDEX_INSTRUMENTS) | set(commodities) | set(CRYPTO_INSTRUMENTS)
    equities = [s for s in equities if s not in skip]
    return {
        "indices": list(INDEX_INSTRUMENTS),
        "crypto": list(CRYPTO_INSTRUMENTS),
        "equities": equities,
        "commodities": commodities,
    }


def _clean_qualifier(raw: Any) -> Optional[str]:
    if raw is None:
        return None
    token = str(raw).strip().upper()
    if token == "":
        return None
    if token not in QUALIFIERS:
        raise MultiLegValidationError("leg qualifier must be MAIN, WING, ADJ, or EXIT")
    return token


def _resolve_qualifier(raw: Dict[str, Any], previous: Optional[Dict[str, Any]]) -> Optional[str]:
    """New legs must be MAIN, WING, ADJ, or EXIT. Blank stays blank and is not stored as EXIT.

    A blank on an existing leg keeps the stored value (null on old rows).
    """
    if "qualifier" in raw:
        cleaned = _clean_qualifier(raw.get("qualifier"))
        if cleaned is not None:
            return cleaned
    if previous is not None:
        return _clean_qualifier(previous.get("qualifier"))
    raise MultiLegValidationError("leg qualifier must be MAIN, WING, ADJ, or EXIT")


def _normalize_leg_input(
    raw: Dict[str, Any],
    *,
    instrument: str,
    header_expiry: date,
    previous: Optional[Dict[str, Any]] = None,
    preserve_lot: bool = False,
    trade_type: str = "",
) -> Dict[str, Any]:
    side = str(raw.get("side") or "").strip().upper()
    right = str(raw.get("option_type") or "").strip().upper()
    if side not in SIDES:
        raise MultiLegValidationError("leg side must be BUY or SELL")
    if right not in OPTION_TYPES:
        raise MultiLegValidationError("leg option_type must be CE or PE")
    strike = _as_float(raw.get("strike_price") if raw.get("strike_price") is not None else raw.get("strike"))
    if strike is None or strike <= 0:
        raise MultiLegValidationError("leg strike_price must be > 0")
    qualifier = _resolve_qualifier(raw, previous)
    ladder = _normalize_trade_type(trade_type) == "LADDER"
    ladder_exit = ladder and qualifier == "EXIT"
    entry_px = _as_float(raw.get("entry_price"))
    entry_time = _parse_dt(raw.get("entry_time"))
    leg_exp = _parse_date(raw.get("leg_expiry_date") or raw.get("expiry") or header_expiry)
    if leg_exp is None:
        raise MultiLegValidationError("leg expiry is required")
    exit_px = _as_float(raw.get("exit_price"))
    exit_time = _parse_dt(raw.get("exit_time"))
    if ladder and not ladder_exit:
        # The main ladder leg has no exit of its own. Ignore a submitted exit.
        exit_px = None
        exit_time = None
    if ladder_exit:
        # The typed price is the exit. Entry is copied from the main leg later.
        # A price alone is enough to count the fill; a clock without a price is not.
        if entry_px is None:
            entry_px = 0.0
        if entry_time is None:
            entry_time = exit_time or datetime.now(IST)
        if exit_px is None:
            exit_time = None
        elif exit_px < 0:
            raise MultiLegValidationError("exit_price must be >= 0")
    else:
        if entry_px is None or entry_px < 0:
            raise MultiLegValidationError("leg entry_price is required")
        if entry_time is None:
            raise MultiLegValidationError("leg entry_time is required")
        if (exit_px is None) ^ (exit_time is None):
            raise MultiLegValidationError("exit price and exit time must both be set to close a leg")
        if exit_px is not None and exit_px < 0:
            raise MultiLegValidationError("exit_price must be >= 0")
    client_lot = _as_int(raw.get("lot_size"))
    contract_lot: Optional[int] = None
    try:
        resolved = resolve_option_contract(instrument, strike, right, leg_exp)
        lot = int(resolved["lot_size"])
        contract_lot = lot
        key = resolved["instrument_key"]
        listed = resolved.get("expiry")
        if isinstance(listed, date) and not isinstance(listed, datetime):
            leg_exp = listed
    except MultiLegValidationError:
        lot = client_lot
        key = str(raw.get("instrument_key") or "").strip() or None
        if not lot or lot <= 0 or not key:
            raise
    # Calendar legs can hold several lots (Safe Calendar buys 4 PE lots).
    # lot_size stays in contract units, so it must be a whole number of lots.
    if (
        contract_lot
        and _normalize_trade_type(trade_type) == "CALENDAR"
        and not is_crypto_instrument(instrument)
        and client_lot
        and client_lot > 0
    ):
        if client_lot % contract_lot:
            raise MultiLegValidationError(
                f"leg size {client_lot} is not a whole number of lots ({contract_lot} per lot)"
            )
        lot = client_lot
    # Ladder + crypto: keep the client size (ladder = filled units across N lots;
    # crypto = Delta lots). Other equity/index types use the master contract lot.
    if (preserve_lot or is_crypto_instrument(instrument)) and client_lot and client_lot > 0:
        lot = client_lot
    ltp = _as_float(raw.get("ltp"))
    delta = _as_float(raw.get("delta"))
    order_id = str(raw.get("upstox_order_id") or "").strip() or None
    leg = {
        "id": _uuid_or_none(raw.get("id")),
        "qualifier": qualifier,
        "side": side,
        "option_type": right,
        "strike_price": strike,
        "leg_expiry_date": leg_exp,
        "entry_price": entry_px,
        "entry_time": entry_time,
        "exit_price": exit_px,
        "exit_time": exit_time,
        "ltp": ltp,
        "delta": delta,
        "lot_size": int(lot),
        "instrument_key": key,
        "upstox_order_id": order_id,
        "instrument": str(instrument or "").strip().upper() or None,
    }
    leg["qty"] = effective_position_qty(instrument, lot)
    leg["leg_pnl"] = leg_pnl_from_row(leg, instrument=instrument)
    return leg


def _header_from_body(body: Dict[str, Any]) -> Dict[str, Any]:
    kind = _normalize_trade_type(body.get("trade_type"))
    if kind not in ACCEPTED_TRADE_TYPES:
        raise MultiLegValidationError(_TRADE_TYPE_ERROR)
    instrument = str(body.get("instrument") or "").strip().upper()
    if not instrument:
        raise MultiLegValidationError("instrument is required")
    spot = _as_float(body.get("spot_price_entry") if body.get("spot_price_entry") is not None else body.get("spot"))
    if spot is None or spot <= 0:
        raise MultiLegValidationError("spot_price_entry must be > 0")
    entry = _parse_date(body.get("entry_date")) or datetime.now(IST).date()
    expiry = _parse_date(body.get("expiry_date") or body.get("expiry"))
    if expiry is None:
        expiry = suggested_expiry(entry, instrument)
    return {
        "trade_type": kind,
        "instrument": instrument,
        "spot_price_entry": spot,
        "entry_date": entry,
        "expiry_date": expiry,
    }


def optional_number_from_body(body: Dict[str, Any], key: str) -> Tuple[bool, Optional[float]]:
    """(present, value). Missing key means leave the stored value alone.

    An empty string or null is present and stores NULL.
    """
    if key not in body:
        return False, None
    raw = body.get(key)
    if raw is None or str(raw).strip() == "":
        return True, None
    value = _as_float(raw)
    if value is None or value != value or value in (float("inf"), float("-inf")):
        raise MultiLegValidationError(f"{key} must be a number")
    return True, value


def max_profit_from_body(body: Dict[str, Any]) -> Tuple[bool, Optional[float]]:
    return optional_number_from_body(body, "max_profit")


def _load_trade_rows(db, trade_id: Optional[str] = None, where_sql: str = "", params: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    clauses = []
    bind = dict(params or {})
    if trade_id:
        clauses.append("t.id = CAST(:id AS uuid)")
        bind["id"] = trade_id
    if where_sql:
        clauses.append(where_sql)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    rows = db.execute(
        text(
            f"""
            SELECT t.id AS trade_id, t.trade_type, t.instrument, t.spot_price_entry,
                   t.entry_date, t.expiry_date, t.status, t.exit_date, t.total_pnl,
                   t.trade_no, t.max_profit, t.green_zone_ce, t.green_zone_pe,
                   t.adj_alert_first_date, t.exit_adj_alert_first_date,
                   t.adj_alert_first_triggered_at, t.exit_adj_alert_first_triggered_at,
                   t.strategy_tag, t.is_paper, t.created_at, t.updated_at,
                   l.id AS leg_id, l.qualifier, l.side, l.option_type, l.strike_price, l.leg_expiry_date,
                   l.entry_price, l.entry_time, l.exit_price, l.exit_time, l.ltp, l.delta,
                   l.lot_size, l.instrument_key, l.leg_pnl, l.upstox_order_id, l.sort_order
            FROM multi_leg_trades t
            LEFT JOIN multi_leg_trade_legs l ON l.trade_id = t.id
            {where}
            ORDER BY t.entry_date DESC, t.created_at DESC, l.sort_order ASC, l.created_at ASC
            """
        ),
        bind,
    ).mappings().all()
    grouped: Dict[str, Dict[str, Any]] = {}
    order: List[str] = []
    for row in rows:
        tid = str(row["trade_id"])
        if tid not in grouped:
            grouped[tid] = {"header": dict(row), "legs": []}
            order.append(tid)
        if row.get("leg_id") is not None:
            grouped[tid]["legs"].append(dict(row))
    return [_public_trade(grouped[tid]["header"], grouped[tid]["legs"]) for tid in order]


def _resolve_contract_lot_for_legs(instrument: Any, legs: Sequence[Dict[str, Any]]) -> Optional[int]:
    """Units in one exchange lot for equity/index/MCX (crypto uses crypto helper)."""
    crypto = contract_qty_per_lot(instrument)
    if crypto is not None:
        return None
    for leg in legs or []:
        try:
            strike = leg.get("strike_price")
            right = leg.get("option_type")
            exp = _parse_date(leg.get("leg_expiry_date") or leg.get("expiry"))
            if strike is None or not right or exp is None:
                continue
            resolved = resolve_option_contract(str(instrument or ""), strike, right, exp)
            lot = _as_int(resolved.get("lot_size"))
            if lot and lot > 0:
                return lot
        except Exception:
            continue
    return None


def _public_leg(
    row: Dict[str, Any],
    *,
    instrument: Any = None,
    contract_lot: Optional[int] = None,
) -> Dict[str, Any]:
    inst = instrument if instrument is not None else row.get("instrument")
    lot = _as_int(row.get("lot_size"))
    qty = effective_position_qty(inst, lot)
    leg = {
        "id": str(row.get("leg_id") or row.get("id")),
        "qualifier": (
            str(row.get("qualifier")).strip().upper()
            if str(row.get("qualifier") or "").strip().upper() in QUALIFIERS
            else None
        ),
        "side": row.get("side"),
        "option_type": row.get("option_type"),
        "strike_price": _as_float(row.get("strike_price")),
        "leg_expiry_date": _parse_date(row.get("leg_expiry_date")).isoformat() if _parse_date(row.get("leg_expiry_date")) else None,
        "entry_price": _as_float(row.get("entry_price")),
        "entry_time": _iso_dt(row.get("entry_time")),
        "exit_price": _as_float(row.get("exit_price")),
        "exit_time": _iso_dt(row.get("exit_time")),
        "ltp": _as_float(row.get("ltp")),
        "delta": _as_float(row.get("delta")),
        "lot_size": lot,
        "qty": qty,
        "contract_lot_size": int(contract_lot) if contract_lot and contract_lot > 0 else None,
        "instrument_key": row.get("instrument_key"),
        "upstox_order_id": (str(row.get("upstox_order_id")).strip() if row.get("upstox_order_id") else None) or None,
    }
    if inst is not None:
        leg["instrument"] = str(inst).strip().upper() or None
    pnl = leg_pnl_from_row(leg, instrument=inst)
    leg["leg_pnl"] = pnl
    leg["exited"] = leg_is_exited(leg)
    leg["direction_sign"] = direction_sign(leg["side"]) if leg.get("side") in SIDES else None
    leg["dte"] = dte_days(leg.get("leg_expiry_date"))
    leg["expired"] = leg_expired(leg)
    return leg


def _public_trade(header: Dict[str, Any], legs: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    instrument = header.get("instrument")
    equity_lot = _resolve_contract_lot_for_legs(instrument, legs)
    public_legs = [
        _public_leg(l, instrument=instrument, contract_lot=equity_lot) for l in legs
    ]
    if _normalize_trade_type(header.get("trade_type")) == "LADDER":
        # Recompute from the main entry. Stored main-leg exits and exit-leg
        # entries from the old screen are not used for display or PnL.
        public_legs = finalize_ladder_legs(public_legs)
    total = trade_pnl(l.get("leg_pnl") for l in public_legs)
    expiry = _parse_date(header.get("expiry_date"))
    calendar: Optional[Dict[str, Any]] = None
    if is_multi_expiry_type(header.get("trade_type")):
        calendar = calendar_expiry_summary(public_legs, fallback=expiry)
        expiry = calendar["nearest_expiry"] or expiry
    entry = _parse_date(header.get("entry_date"))
    per_lot = contract_qty_per_lot(instrument)
    if per_lot is None and equity_lot:
        per_lot = float(equity_lot)
    out = {
        "id": str(header.get("trade_id") or header.get("id")),
        "trade_no": _as_int(header.get("trade_no")),
        "trade_type": header.get("trade_type"),
        "instrument": header.get("instrument"),
        "contract_qty_per_lot": per_lot,
        "spot_price_entry": _as_float(header.get("spot_price_entry")),
        "entry_date": entry.isoformat() if entry else None,
        "expiry_date": expiry.isoformat() if expiry else None,
        "max_profit": _as_float(header.get("max_profit")),
        "green_zone_ce": _as_float(header.get("green_zone_ce")),
        "green_zone_pe": _as_float(header.get("green_zone_pe")),
        "adj_alert_first_date": (
            _parse_date(header.get("adj_alert_first_date")).isoformat()
            if _parse_date(header.get("adj_alert_first_date"))
            else None
        ),
        "exit_adj_alert_first_date": (
            _parse_date(header.get("exit_adj_alert_first_date")).isoformat()
            if _parse_date(header.get("exit_adj_alert_first_date"))
            else None
        ),
        "adj_alert_first_triggered_at": _iso_dt(header.get("adj_alert_first_triggered_at")),
        "exit_adj_alert_first_triggered_at": _iso_dt(
            header.get("exit_adj_alert_first_triggered_at")
        ),
        "status": header.get("status"),
        "exit_date": _iso_dt(header.get("exit_date")),
        "dte": dte_days(expiry),
        "total_pnl": total,
        "created_at": _iso_dt(header.get("created_at")),
        "updated_at": _iso_dt(header.get("updated_at")),
        "legs": public_legs,
    }
    if calendar is not None:
        out["expiries"] = [d.isoformat() for d in calendar["expiries"]]
        out["open_expiries"] = [d.isoformat() for d in calendar["open_expiries"]]
        out["expired_open_legs"] = calendar["expired_open_legs"]
    tag = strategy_tag_of(header)
    if tag:
        out["strategy_tag"] = tag
    if is_safe_calendar(out):
        from backend.services.multi_leg_safe_calendar import trade_expiries

        out["safe_calendar"] = trade_expiries(public_legs)
    out["is_paper"] = _as_flag(header.get("is_paper"))
    return out


def _as_flag(raw: Any) -> bool:
    """Postgres booleans, plus the text forms a driver might return."""
    if isinstance(raw, bool):
        return raw
    if raw in (1, 0):
        return bool(raw)
    return str(raw or "").strip().lower() in ("t", "true", "1", "yes")


def is_paper_trade(trade: Dict[str, Any]) -> bool:
    return _as_flag((trade or {}).get("is_paper"))


def pnl_split(trades: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """Live and paper P&L kept apart so a forward test is not mixed into live totals."""
    live = 0.0
    paper = 0.0
    live_n = 0
    paper_n = 0
    for trade in trades or []:
        pnl = _as_float(trade.get("total_pnl"))
        if pnl is None:
            continue
        if is_paper_trade(trade):
            paper += pnl
            paper_n += 1
        else:
            live += pnl
            live_n += 1
    return {
        "live_pnl": round(live, 4),
        "paper_pnl": round(paper, 4),
        "live_count": live_n,
        "paper_count": paper_n,
    }


def _calendar_header_expiry(trade_type: Any, legs: Sequence[Dict[str, Any]], fallback: date) -> date:
    """Stored expiry_date: unchanged for single-expiry types, nearest open leg for Calendar."""
    if not is_multi_expiry_type(trade_type):
        return fallback
    summary = calendar_expiry_summary(legs, fallback=fallback)
    return summary["nearest_expiry"] or fallback


def _insert_leg(conn, trade_id: str, leg: Dict[str, Any], sort_order: int) -> None:
    conn.execute(
        text(
            """
            INSERT INTO multi_leg_trade_legs (
                id, trade_id, qualifier, side, option_type, strike_price, leg_expiry_date,
                entry_price, entry_time, exit_price, exit_time, ltp, delta,
                lot_size, instrument_key, leg_pnl, upstox_order_id, sort_order
            ) VALUES (
                CAST(:id AS uuid), CAST(:trade_id AS uuid), :qualifier, :side, :option_type, :strike_price, :leg_expiry_date,
                :entry_price, :entry_time, :exit_price, :exit_time, :ltp, :delta,
                :lot_size, :instrument_key, :leg_pnl, :upstox_order_id, :sort_order
            )
            """
        ),
        {
            "id": leg.get("id") or str(uuid.uuid4()),
            "trade_id": trade_id,
            "qualifier": leg.get("qualifier"),
            "side": leg["side"],
            "option_type": leg["option_type"],
            "strike_price": leg["strike_price"],
            "leg_expiry_date": leg["leg_expiry_date"],
            "entry_price": leg["entry_price"],
            "entry_time": leg["entry_time"],
            "exit_price": leg["exit_price"],
            "exit_time": leg["exit_time"],
            "ltp": leg.get("ltp"),
            "delta": leg.get("delta"),
            "lot_size": leg["lot_size"],
            "instrument_key": leg["instrument_key"],
            "leg_pnl": leg.get("leg_pnl"),
            "upstox_order_id": (str(leg.get("upstox_order_id")).strip() if leg.get("upstox_order_id") else None) or None,
            "sort_order": sort_order,
        },
    )


def _store_total(conn, trade_id: str, total: Optional[float]) -> None:
    conn.execute(
        text(
            """
            UPDATE multi_leg_trades
            SET total_pnl = :pnl, updated_at = NOW()
            WHERE id = CAST(:id AS uuid)
            """
        ),
        {"id": trade_id, "pnl": total},
    )


def create_trade(body: Dict[str, Any]) -> Dict[str, Any]:
    ensure_multi_leg_tables()
    header = _header_from_body(body)
    raw_legs = body.get("legs") or []
    if not isinstance(raw_legs, list):
        raise MultiLegValidationError("legs must be a list")
    assert_min_legs(header["trade_type"], len(raw_legs))
    preserve_lot = header["trade_type"] == "LADDER"
    legs = [
        _normalize_leg_input(
            raw,
            instrument=header["instrument"],
            header_expiry=header["expiry_date"],
            preserve_lot=preserve_lot,
            trade_type=header["trade_type"],
        )
        for raw in raw_legs
    ]
    if header["trade_type"] == "LADDER":
        legs = _drop_blank_ladder_exits(finalize_ladder_legs(legs))
    header["expiry_date"] = _calendar_header_expiry(header["trade_type"], legs, header["expiry_date"])
    strategy_tag = None
    if str(body.get("strategy_tag") or "").strip():
        strategy_tag = strategy_tag_of(body)
        if strategy_tag is None:
            raise MultiLegValidationError("strategy_tag must be " + ", ".join(STRATEGY_TAGS))
        if strategy_tag == SAFE_CALENDAR_TAG and header["trade_type"] != "CALENDAR":
            raise MultiLegValidationError("SAFE_CALENDAR is only valid on a CALENDAR trade")
    status = status_after_save(closing=False, legs=legs)
    trade_id = str(uuid.uuid4())
    total = trade_pnl(l.get("leg_pnl") for l in legs)
    _, max_profit = max_profit_from_body(body)
    _, green_ce = optional_number_from_body(body, "green_zone_ce")
    _, green_pe = optional_number_from_body(body, "green_zone_pe")
    db = SessionLocal()
    try:
        trade_no = allocate_trade_no(db)
        db.execute(
            text(
                """
                INSERT INTO multi_leg_trades (
                    id, trade_type, instrument, spot_price_entry, entry_date, expiry_date,
                    status, total_pnl, trade_no, max_profit, green_zone_ce, green_zone_pe,
                    strategy_tag, is_paper
                ) VALUES (
                    CAST(:id AS uuid), :trade_type, :instrument, :spot, :entry_date, :expiry_date,
                    :status, :pnl, :trade_no, :max_profit, :green_zone_ce, :green_zone_pe,
                    :strategy_tag, :is_paper
                )
                """
            ),
            {
                "id": trade_id,
                "trade_type": header["trade_type"],
                "instrument": header["instrument"],
                "spot": header["spot_price_entry"],
                "entry_date": header["entry_date"],
                "expiry_date": header["expiry_date"],
                "status": status,
                "pnl": total,
                "trade_no": trade_no,
                "max_profit": max_profit,
                "green_zone_ce": green_ce,
                "green_zone_pe": green_pe,
                "strategy_tag": strategy_tag,
                "is_paper": bool(body.get("is_paper")) and strategy_tag == SAFE_CALENDAR_TAG,
            },
        )
        for i, leg in enumerate(legs):
            _insert_leg(db, trade_id, leg, i)
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
    try:
        from backend.services.multi_leg_ws_ltp import sync_subscriptions

        sync_subscriptions()
    except Exception:
        logger.info("multi_leg ws sync after create failed")
    found = get_trade(trade_id)
    if not found:
        raise MultiLegValidationError("trade was saved but could not be reloaded")
    return found


def get_trade(trade_id: str) -> Optional[Dict[str, Any]]:
    ensure_multi_leg_tables()
    db = SessionLocal()
    try:
        rows = _load_trade_rows(db, trade_id=trade_id)
    finally:
        db.close()
    return rows[0] if rows else None


def _query_trades(where_sql: str = "", params: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
    ensure_multi_leg_tables()
    db = SessionLocal()
    try:
        return _load_trade_rows(db, where_sql=where_sql, params=params)
    finally:
        db.close()


def list_active() -> List[Dict[str, Any]]:
    """Open Straddle, Iron Fly, Iron Condor, Calendar, and Unclassified trades. Ladders are excluded."""
    return _query_trades("t.status = 'ACTIVE' AND t.trade_type <> 'LADDER'")


def list_report(
    *,
    status: Optional[str] = None,
    instrument: Optional[str] = None,
    trade_type: Optional[str] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    paper: Optional[str] = None,
) -> List[Dict[str, Any]]:
    clauses: List[str] = ["t.trade_type <> 'LADDER'"]
    params: Dict[str, Any] = {}
    st = str(status or "").strip().upper()
    if st and st != "ALL":
        if st not in STATUSES:
            raise MultiLegValidationError("status filter must be ACTIVE, CLOSED, or ALL")
        clauses.append("t.status = :status")
        params["status"] = st
    inst = str(instrument or "").strip().upper()
    if inst:
        clauses.append("UPPER(t.instrument) = :instrument")
        params["instrument"] = inst
    kind = _normalize_trade_type(trade_type) if str(trade_type or "").strip() else ""
    if kind:
        if kind == "LADDER" or kind not in ACCEPTED_TRADE_TYPES:
            raise MultiLegValidationError("trade_type filter is invalid")
        clauses.append("t.trade_type = :trade_type")
        params["trade_type"] = kind
    start = _parse_date(date_from)
    end = _parse_date(date_to)
    if start:
        clauses.append("t.entry_date >= :date_from")
        params["date_from"] = start
    if end:
        clauses.append("t.entry_date <= :date_to")
        params["date_to"] = end
    mode = str(paper or "").strip().upper()
    if mode in ("PAPER", "1", "TRUE"):
        clauses.append("COALESCE(t.is_paper, FALSE) = TRUE")
    elif mode in ("LIVE", "0", "FALSE"):
        clauses.append("COALESCE(t.is_paper, FALSE) = FALSE")
    elif mode and mode != "ALL":
        raise MultiLegValidationError("paper filter must be ALL, LIVE, or PAPER")
    where = " AND ".join(clauses)
    return _query_trades(where, params)


def list_ladder_report() -> List[Dict[str, Any]]:
    """Active and closed Ladder trades for the Ladder Report tab."""
    trades = _query_trades("t.trade_type = 'LADDER'")
    try:
        annotate_adjustment_alerts(trades, persist=False)
    except Exception:
        logger.info("ladder report spot annotate failed", exc_info=True)
    keys: List[str] = []
    for trade in trades:
        trade["future_ltp"] = None
        if str(trade.get("status") or "").strip().upper() != "ACTIVE":
            continue
        try:
            fik = resolve_future_instrument_key(trade.get("instrument"), trade.get("expiry_date"))
        except Exception:
            logger.info("ladder future resolve failed for %s", trade.get("instrument"), exc_info=True)
            fik = None
        trade["_future_key"] = fik
        if fik:
            keys.append(fik)
    ltps: Dict[str, Optional[float]] = {}
    if keys:
        try:
            ltps = _fetch_ltps(keys)
        except Exception:
            logger.info("ladder future ltp fetch failed", exc_info=True)
    for trade in trades:
        fik = trade.pop("_future_key", None)
        if fik:
            trade["future_ltp"] = ltps.get(fik)
    return trades


def update_trade(trade_id: str, body: Dict[str, Any]) -> Dict[str, Any]:
    """Edit header and legs. Partial exits stay ACTIVE (close is a separate call)."""
    ensure_multi_leg_tables()
    current = get_trade(trade_id)
    if not current:
        raise MultiLegNotFound("trade not found")
    # A closed ladder stays on Ladder Report and can still be edited. Other
    # closed trades stay locked.
    ladder_closed = (
        _normalize_trade_type(current.get("trade_type")) == "LADDER"
        and str(current.get("status") or "").strip().upper() == "CLOSED"
    )
    if str(current.get("status") or "").strip().upper() != "ACTIVE" and not ladder_closed:
        raise MultiLegValidationError("only ACTIVE trades can be edited")
    merged = {
        "trade_type": body.get("trade_type") or current.get("trade_type"),
        "instrument": body.get("instrument") or current.get("instrument"),
        "spot_price_entry": body.get("spot_price_entry")
        if body.get("spot_price_entry") is not None
        else current.get("spot_price_entry"),
        "entry_date": body.get("entry_date") or current.get("entry_date"),
        "expiry_date": body.get("expiry_date") or current.get("expiry_date"),
    }
    header = _header_from_body(merged)
    raw_legs = body.get("legs")
    if raw_legs is None:
        legs_in = []
        for existing in current.get("legs") or []:
            legs_in.append(existing)
        raw_legs = legs_in
    if not isinstance(raw_legs, list):
        raise MultiLegValidationError("legs must be a list")
    # Keep stored LTP/delta when the client omits them so a field edit does not blank quotes.
    # upstox_order_id stays on the leg so a later sync still dedupes after Edit.
    by_id = {str(l.get("id")): l for l in (current.get("legs") or [])}
    prepared: List[Dict[str, Any]] = []
    for raw in raw_legs:
        filled = dict(raw)
        prev = by_id.get(str(raw.get("id") or ""))
        if prev:
            if filled.get("ltp") is None:
                filled["ltp"] = prev.get("ltp")
            if filled.get("delta") is None:
                filled["delta"] = prev.get("delta")
            if not str(filled.get("upstox_order_id") or "").strip():
                filled["upstox_order_id"] = prev.get("upstox_order_id")
        prepared.append(
            _normalize_leg_input(
                filled,
                instrument=header["instrument"],
                header_expiry=header["expiry_date"],
                previous=prev,
                preserve_lot=header["trade_type"] == "LADDER",
                trade_type=header["trade_type"],
            )
        )
    if header["trade_type"] == "LADDER":
        prepared = _drop_blank_ladder_exits(finalize_ladder_legs(prepared))
    # Manual min-leg rules stay for the three typed structures. Sync may save
    # UNCLASSIFIED with any leg count; Edit keeps that type until the user corrects it.
    if header["trade_type"] == "UNCLASSIFIED":
        if not prepared:
            raise MultiLegValidationError("UNCLASSIFIED trade needs at least one leg")
    else:
        assert_min_legs(header["trade_type"], len(prepared))
    header["expiry_date"] = _calendar_header_expiry(header["trade_type"], prepared, header["expiry_date"])
    status = "CLOSED" if ladder_closed else status_after_save(closing=False, legs=prepared)
    status_guard = "CLOSED" if ladder_closed else "ACTIVE"
    total = trade_pnl(l.get("leg_pnl") for l in prepared)
    # Exit and other saves that omit max_profit or green zones must not null the stored values.
    max_set, max_profit = max_profit_from_body(body)
    ce_set, green_ce = optional_number_from_body(body, "green_zone_ce")
    pe_set, green_pe = optional_number_from_body(body, "green_zone_pe")
    extra_sets = []
    params: Dict[str, Any] = {
        "id": trade_id,
        "trade_type": header["trade_type"],
        "instrument": header["instrument"],
        "spot": header["spot_price_entry"],
        "entry_date": header["entry_date"],
        "expiry_date": header["expiry_date"],
        "status": status,
        "pnl": total,
    }
    if max_set:
        extra_sets.append("max_profit = :max_profit")
        params["max_profit"] = max_profit
    if ce_set:
        extra_sets.append("green_zone_ce = :green_zone_ce")
        params["green_zone_ce"] = green_ce
    if pe_set:
        extra_sets.append("green_zone_pe = :green_zone_pe")
        params["green_zone_pe"] = green_pe
    extra_sql = (",\n                    ".join(extra_sets) + ",") if extra_sets else ""
    db = SessionLocal()
    try:
        db.execute(
            text(
                f"""
                UPDATE multi_leg_trades SET
                    trade_type = :trade_type,
                    instrument = :instrument,
                    spot_price_entry = :spot,
                    entry_date = :entry_date,
                    expiry_date = :expiry_date,
                    status = :status,
                    total_pnl = :pnl,
                    {extra_sql}
                    updated_at = NOW()
                WHERE id = CAST(:id AS uuid) AND status = '{status_guard}'
                """
            ),
            params,
        )
        db.execute(
            text("DELETE FROM multi_leg_trade_legs WHERE trade_id = CAST(:id AS uuid)"),
            {"id": trade_id},
        )
        for i, leg in enumerate(prepared):
            _insert_leg(db, trade_id, leg, i)
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
    try:
        from backend.services.multi_leg_ws_ltp import sync_subscriptions

        sync_subscriptions()
    except Exception:
        logger.info("multi_leg ws sync after update failed")
    found = get_trade(trade_id)
    if not found:
        raise MultiLegValidationError("trade could not be reloaded")
    return found


def close_trade(trade_id: str, body: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    ensure_multi_leg_tables()
    current = get_trade(trade_id)
    if not current:
        raise MultiLegNotFound("trade not found")
    if current.get("status") != "ACTIVE":
        raise MultiLegValidationError("trade is already closed")
    payload = dict(body or {})
    kind = _normalize_trade_type(payload.get("trade_type") or current.get("trade_type"))
    if kind == "LADDER":
        source = payload.get("legs") if payload.get("legs") else list(current.get("legs") or [])
        # Raises before any write when no EXIT leg has both price and time.
        adjusted = apply_ladder_exit_balance(source)
        current = update_trade(trade_id, {**current, **payload, "trade_type": "LADDER", "legs": adjusted})
        legs = current.get("legs") or adjusted
    else:
        if payload.get("legs"):
            current = update_trade(trade_id, {**current, **payload, "legs": payload["legs"]})
        legs = current.get("legs") or []
        assert_ready_to_close(legs)
    exit_at = datetime.now(IST)
    total = trade_pnl(l.get("leg_pnl") for l in legs)
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                UPDATE multi_leg_trades SET
                    status = 'CLOSED',
                    exit_date = :exit_date,
                    total_pnl = :pnl,
                    updated_at = NOW()
                WHERE id = CAST(:id AS uuid) AND status = 'ACTIVE'
                """
            ),
            {"id": trade_id, "exit_date": exit_at, "pnl": total},
        )
        db.commit()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
    try:
        from backend.services.multi_leg_ws_ltp import sync_subscriptions

        sync_subscriptions()
    except Exception:
        logger.info("multi_leg ws sync after close failed")
    found = get_trade(trade_id)
    if not found:
        raise MultiLegValidationError("trade could not be reloaded")
    return found


def delete_trade(trade_id: str) -> None:
    ensure_multi_leg_tables()
    db = SessionLocal()
    try:
        result = db.execute(
            text("DELETE FROM multi_leg_trades WHERE id = CAST(:id AS uuid)"),
            {"id": trade_id},
        )
        db.commit()
        if getattr(result, "rowcount", 0) == 0:
            raise MultiLegNotFound("trade not found")
    except MultiLegNotFound:
        db.rollback()
        raise
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
    try:
        from backend.services.multi_leg_ws_ltp import sync_subscriptions

        sync_subscriptions()
    except Exception:
        logger.info("multi_leg ws sync after delete failed")


def _spot_names_for_trades(trades: Sequence[Dict[str, Any]]) -> List[str]:
    need: List[str] = []
    for trade in trades or []:
        if not _trade_needs_spot(trade):
            continue
        name = str(trade.get("instrument") or "").strip().upper()
        if name and name not in need:
            need.append(name)
        if is_safe_calendar(trade) and VIX_SPOT_NAME not in need:
            need.append(VIX_SPOT_NAME)
    return need


def refresh_active_quotes() -> Dict[str, Any]:
    """Batch LTP + option-greek for open legs, future LTP for the collapsed row, persist, and refresh WS subscriptions."""
    now = time.monotonic()
    cached = _QUOTE_REFRESH_CACHE.get("payload")
    if cached is not None and (now - float(_QUOTE_REFRESH_CACHE.get("at") or 0)) < _QUOTE_REFRESH_TTL:
        return cached
    with _QUOTE_REFRESH_LOCK:
        now = time.monotonic()
        cached = _QUOTE_REFRESH_CACHE.get("payload")
        if cached is not None and (now - float(_QUOTE_REFRESH_CACHE.get("at") or 0)) < _QUOTE_REFRESH_TTL:
            return cached
        payload = _refresh_active_quotes_uncached()
        _QUOTE_REFRESH_CACHE["payload"] = payload
        _QUOTE_REFRESH_CACHE["at"] = time.monotonic()
        return payload


def _refresh_active_quotes_uncached() -> Dict[str, Any]:
    """Batch LTP + option-greek for open legs, future LTP for the collapsed row, persist, and refresh WS subscriptions."""
    started = time.perf_counter()
    ensure_multi_leg_tables()
    # Marks include open ladders so Ladder Report can show the saved LTP.
    # The payload returned below is still the non-ladder Active tab.
    trades = _query_trades("t.status = 'ACTIVE'")
    open_legs: List[Dict[str, Any]] = []
    ladder_trades: List[Dict[str, Any]] = []
    for trade in trades:
        is_ladder = _normalize_trade_type(trade.get("trade_type")) == "LADDER"
        if is_ladder:
            ladder_trades.append(trade)
        for leg in trade.get("legs") or []:
            leg["_ladder"] = is_ladder
            leg["_instrument"] = trade.get("instrument")
            # An EXIT row is an exit fill, not a position to mark against its own price.
            if is_ladder and _qualifier_token(leg) == "EXIT":
                continue
            if leg.get("exited"):
                continue
            quote_key = quote_instrument_key(
                trade.get("instrument"),
                leg.get("strike_price"),
                leg.get("option_type"),
                _parse_date(leg.get("leg_expiry_date")),
                leg.get("instrument_key"),
            )
            if quote_key:
                leg["instrument_key"] = quote_key
            elif not leg.get("instrument_key"):
                continue
            if not leg.get("lot_size"):
                try:
                    resolved = resolve_option_contract(
                        trade.get("instrument"),
                        leg.get("strike_price"),
                        leg.get("option_type"),
                        _parse_date(leg.get("leg_expiry_date")),
                    )
                    if not leg.get("instrument_key"):
                        leg["instrument_key"] = resolved["instrument_key"]
                    leg["lot_size"] = resolved["lot_size"]
                except MultiLegValidationError:
                    if not leg.get("instrument_key"):
                        continue
            if leg.get("instrument_key"):
                open_legs.append(leg)
    keys = []
    seen = set()
    for leg in open_legs:
        ik = str(leg.get("instrument_key") or "").strip()
        if ik and ik not in seen:
            seen.add(ik)
            keys.append(ik)
    future_by_trade: Dict[str, Optional[str]] = {}
    batch_keys = list(keys)
    batch_seen = set(keys)
    for trade in trades:
        tid = str(trade.get("id") or "")
        try:
            fik = resolve_future_instrument_key(trade.get("instrument"), trade.get("expiry_date"))
        except Exception:
            logger.info("multi_leg future resolve failed for %s", trade.get("instrument"), exc_info=True)
            fik = None
        future_by_trade[tid] = fik
        if fik and fik not in batch_seen:
            batch_seen.add(fik)
            batch_keys.append(fik)
    quote_error = None
    ltps: Dict[str, Optional[float]] = {}
    deltas: Dict[str, Optional[float]] = {}
    spots: Optional[Dict[str, Optional[float]]] = None
    try:
        spot_names = _spot_names_for_trades(trades)
        with ThreadPoolExecutor(max_workers=3) as pool:
            fut_ltp = pool.submit(_fetch_ltps, batch_keys)
            fut_delta = pool.submit(_fetch_deltas, keys)
            fut_spot = pool.submit(underlying_spot_ltps, spot_names) if spot_names else None
            ltps = fut_ltp.result()
            deltas = fut_delta.result()
            if fut_spot is not None:
                spots = fut_spot.result()
    except Exception as exc:
        quote_error = str(exc)[:200]
        logger.info("multi_leg quote refresh failed: %s", exc)
    db = SessionLocal()
    try:
        for leg in open_legs:
            ik = str(leg.get("instrument_key") or "")
            ltp = ltps.get(ik)
            delta = deltas.get(ik)
            if ltp is None and delta is None and quote_error:
                continue
            # Keep the last persisted LTP when the live quote is missing.
            use_ltp = ltp if ltp is not None else _as_float(leg.get("ltp"))
            use_delta = delta if delta is not None else _as_float(leg.get("delta"))
            if leg.get("_ladder"):
                # Remainder PnL is written with the other ladder legs below.
                if use_ltp is not None:
                    leg["ltp"] = use_ltp
                if use_delta is not None:
                    leg["delta"] = use_delta
                continue
            pnl = leg_pnl(
                leg.get("side"),
                leg.get("entry_price"),
                use_ltp,
                leg.get("lot_size"),
                instrument=leg.get("_instrument") or leg.get("instrument"),
            )
            db.execute(
                text(
                    """
                    UPDATE multi_leg_trade_legs SET
                        instrument_key = COALESCE(:ik, instrument_key),
                        ltp = :ltp,
                        delta = :delta,
                        leg_pnl = :pnl,
                        updated_at = NOW()
                    WHERE id = CAST(:id AS uuid)
                      AND exit_time IS NULL
                    """
                ),
                {
                    "id": leg["id"],
                    "ik": ik or None,
                    "ltp": use_ltp,
                    "delta": use_delta,
                    "pnl": pnl,
                },
            )
        for trade in ladder_trades:
            priced = finalize_ladder_legs(trade.get("legs") or [])
            for leg in priced:
                if not leg.get("id"):
                    continue
                db.execute(
                    text(
                        """
                        UPDATE multi_leg_trade_legs SET
                            entry_price = :entry_price,
                            entry_time = :entry_time,
                            exit_price = :exit_price,
                            exit_time = :exit_time,
                            ltp = :ltp,
                            delta = :delta,
                            leg_pnl = :pnl,
                            updated_at = NOW()
                        WHERE id = CAST(:id AS uuid)
                        """
                    ),
                    {
                        "id": leg["id"],
                        "entry_price": leg.get("entry_price"),
                        "entry_time": _parse_dt(leg.get("entry_time")),
                        "exit_price": leg.get("exit_price"),
                        "exit_time": _parse_dt(leg.get("exit_time")),
                        "ltp": leg.get("ltp"),
                        "delta": leg.get("delta"),
                        "pnl": leg.get("leg_pnl"),
                    },
                )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("multi_leg quote persist failed")
    finally:
        db.close()
    # Recompute trade totals from stored legs.
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                UPDATE multi_leg_trades t SET
                    total_pnl = s.pnl,
                    updated_at = NOW()
                FROM (
                    SELECT trade_id, SUM(leg_pnl) AS pnl
                    FROM multi_leg_trade_legs
                    WHERE trade_id IS NOT NULL
                    GROUP BY trade_id
                ) s
                WHERE t.id = s.trade_id AND t.status = 'ACTIVE'
                """
            )
        )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("multi_leg total pnl refresh failed")
    finally:
        db.close()
    try:
        from backend.services.multi_leg_ws_ltp import sync_subscriptions

        sync_subscriptions()
    except Exception as exc:
        logger.info("multi_leg ws sync during quote refresh failed: %s", exc)
    trades = list_active()
    annotate_adjustment_alerts(trades, spots=spots)
    for trade in trades:
        fik = future_by_trade.get(str(trade.get("id") or ""))
        trade["future_ltp"] = ltps.get(fik) if fik else None
    logger.info(
        "multi_leg quote refresh %.3fs keys=%s trades=%s",
        time.perf_counter() - started,
        len(keys),
        len(trades),
    )
    return {
        "ok": quote_error is None,
        "quote_error": quote_error,
        "keys": len(keys),
        "trades": trades,
    }


def reprice_ladder_on_ltp(leg_id: str, ltp: float, ts: datetime) -> bool:
    """Update a ladder from a live tick. Returns True when the leg is on a ladder.

    Exit legs are not marked as if their price were an entry. The main leg's
    open remainder is marked to this LTP. A stored exit on the main leg is cleared.
    """
    db = SessionLocal()
    ladder = False
    try:
        meta = db.execute(
            text(
                """
                SELECT t.id AS trade_id, t.trade_type, l.qualifier
                FROM multi_leg_trade_legs l
                JOIN multi_leg_trades t ON t.id = l.trade_id
                WHERE l.id = CAST(:id AS uuid)
                """
            ),
            {"id": leg_id},
        ).mappings().first()
        if not meta or _normalize_trade_type(meta["trade_type"]) != "LADDER":
            return False
        ladder = True
        if _qualifier_token({"qualifier": meta.get("qualifier")}) != "EXIT":
            db.execute(
                text(
                    """
                    UPDATE multi_leg_trade_legs
                    SET ltp = :ltp, updated_at = :ts
                    WHERE id = CAST(:id AS uuid)
                    """
                ),
                {"id": leg_id, "ltp": ltp, "ts": ts},
            )
        rows = db.execute(
            text(
                """
                SELECT id AS leg_id, qualifier, side, option_type, strike_price,
                       entry_price, entry_time, exit_price, exit_time, ltp, delta, lot_size
                FROM multi_leg_trade_legs
                WHERE trade_id = CAST(:trade_id AS uuid)
                ORDER BY sort_order ASC, created_at ASC
                """
            ),
            {"trade_id": str(meta["trade_id"])},
        ).mappings().all()
        raw = []
        for row in rows:
            leg = dict(row)
            leg["id"] = str(leg.pop("leg_id"))
            raw.append(leg)
        priced = finalize_ladder_legs(raw)
        for leg in priced:
            db.execute(
                text(
                    """
                    UPDATE multi_leg_trade_legs SET
                        entry_price = :entry_price,
                        entry_time = :entry_time,
                        exit_price = :exit_price,
                        exit_time = :exit_time,
                        ltp = :ltp,
                        leg_pnl = :pnl,
                        updated_at = :ts
                    WHERE id = CAST(:id AS uuid)
                    """
                ),
                {
                    "id": leg["id"],
                    "entry_price": leg.get("entry_price"),
                    "entry_time": _parse_dt(leg.get("entry_time")),
                    "exit_price": leg.get("exit_price"),
                    "exit_time": _parse_dt(leg.get("exit_time")),
                    "ltp": leg.get("ltp"),
                    "pnl": leg.get("leg_pnl"),
                    "ts": ts,
                },
            )
        total = trade_pnl(leg.get("leg_pnl") for leg in priced)
        db.execute(
            text(
                """
                UPDATE multi_leg_trades
                SET total_pnl = :pnl, updated_at = :ts
                WHERE id = CAST(:id AS uuid) AND status = 'ACTIVE'
                """
            ),
            {"id": str(meta["trade_id"]), "pnl": total, "ts": ts},
        )
        db.commit()
        return True
    except Exception:
        db.rollback()
        logger.debug("ladder ltp reprice failed for %s", leg_id, exc_info=True)
        return ladder
    finally:
        db.close()


def active_open_leg_keys() -> List[Dict[str, Any]]:
    """Open (not exited) active legs for the websocket sidecar."""
    ensure_multi_leg_tables()
    db = SessionLocal()
    try:
        rows = db.execute(
            text(
                """
                SELECT l.id AS leg_id, l.instrument_key, l.side, l.entry_price, l.lot_size,
                       l.strike_price, l.option_type, l.leg_expiry_date, t.instrument
                FROM multi_leg_trade_legs l
                JOIN multi_leg_trades t ON t.id = l.trade_id
                WHERE t.status = 'ACTIVE'
                  AND l.exit_time IS NULL
                  AND l.instrument_key IS NOT NULL
                  AND TRIM(l.instrument_key) <> ''
                  AND NOT (
                    t.trade_type = 'LADDER'
                    AND UPPER(COALESCE(l.qualifier, '')) = 'EXIT'
                  )
                """
            )
        ).mappings().all()
        out: List[Dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            mapped = quote_instrument_key(
                item.get("instrument"),
                item.get("strike_price"),
                item.get("option_type"),
                item.get("leg_expiry_date"),
                item.get("instrument_key"),
            )
            if mapped:
                item["instrument_key"] = mapped
            out.append(item)
        return out
    finally:
        db.close()
