"""
Underlying → current-month stock future contract.

Same contract other pages trade: ``arbitrage_master.currmth_*`` (rolled by the 09:10
arbitrage setup, which skips the front month after the 20th). Every candidate is
checked against its real expiry date (parsed from the contract symbol / instruments
master, so NSE holiday-shifted expiries are honoured): an expired currmth falls back
to nextmth, then to the nearest unexpired FUT in the instruments file.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from datetime import date, datetime
from typing import Any, Callable, Dict, Iterable, List, Optional

import pytz
from sqlalchemy import text

logger = logging.getLogger(__name__)

IST = pytz.timezone("Asia/Kolkata")

# arbitrage_master changes at the 09:10 roll; a short TTL inside the day picks that up.
_MASTER_TTL_S = 900.0

_EXPIRY_RE = re.compile(r"\bFUT\s+(\d{1,2})\s+([A-Za-z]{3})\s+(\d{2}|\d{4})\s*$")

_lock = threading.Lock()
_master_cache: Dict[str, Any] = {"day": None, "loaded_at": 0.0, "rows": {}}
_instr_cache: Dict[str, Any] = {"day": None, "futs": None}
_resolved: Dict[tuple, Optional[Dict[str, Any]]] = {}


def ist_today() -> date:
    return datetime.now(IST).date()


def contract_expiry(fut_symbol: Any) -> Optional[date]:
    """Expiry date from an Upstox FUT trading symbol like ``NMDC FUT 29 DEC 26``."""
    m = _EXPIRY_RE.search(str(fut_symbol or "").strip())
    if not m:
        return None
    day, mon, yr = m.groups()
    fmt = "%d %b %Y" if len(yr) == 4 else "%d %b %y"
    try:
        return datetime.strptime(f"{day} {mon.title()} {yr}", fmt).date()
    except ValueError:
        return None


def _ms_to_ist_date(ms: Any) -> Optional[date]:
    try:
        v = int(ms or 0)
    except (TypeError, ValueError):
        return None
    if v <= 0:
        return None
    return datetime.fromtimestamp(v / 1000.0, tz=IST).date()


def choose_current_contract(
    master_row: Optional[Dict[str, Any]],
    instrument_futs: Optional[Iterable[Dict[str, Any]]],
    today: date,
) -> Optional[Dict[str, Any]]:
    """Pick the first unexpired contract: master currmth, master nextmth, then instruments."""
    if master_row:
        for sym_k, key_k in (("cur_symbol", "cur_key"), ("next_symbol", "next_key")):
            ik = str(master_row.get(key_k) or "").strip()
            if not ik:
                continue
            sym = str(master_row.get(sym_k) or "").strip()
            exp = contract_expiry(sym)
            if exp is not None and exp < today:
                continue
            return {"fut_symbol": sym or str(master_row.get("stock") or ""), "instrument_key": ik, "expiry": exp}
    upcoming = []
    for inst in instrument_futs or ():
        ik = str(inst.get("instrument_key") or "").strip()
        exp = _ms_to_ist_date(inst.get("expiry")) or contract_expiry(inst.get("trading_symbol"))
        if ik and exp is not None and exp >= today:
            upcoming.append((exp, ik, str(inst.get("trading_symbol") or "").strip()))
    if not upcoming:
        return None
    exp, ik, sym = min(upcoming)
    return {"fut_symbol": sym, "instrument_key": ik, "expiry": exp}


def _load_master_rows() -> Dict[str, Dict[str, Any]]:
    from backend.database import engine

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT stock, currmth_future_symbol, currmth_future_instrument_key,
                       nextmth_future_symbol, nextmth_future_instrement_key
                FROM arbitrage_master
                """
            )
        ).fetchall()
    out: Dict[str, Dict[str, Any]] = {}
    for r in rows:
        stock = str(r[0] or "").strip().upper()
        if not stock:
            continue
        out[stock] = {
            "stock": stock,
            "cur_symbol": r[1],
            "cur_key": r[2],
            "next_symbol": r[3],
            "next_key": r[4],
        }
    return out


def _master_rows(today: date) -> Dict[str, Dict[str, Any]]:
    now = time.monotonic()
    with _lock:
        if _master_cache["day"] == today and now - float(_master_cache["loaded_at"]) < _MASTER_TTL_S:
            return _master_cache["rows"]
    try:
        rows = _load_master_rows()
    except Exception as e:
        logger.warning("futures contract resolver: arbitrage_master load failed: %s", e)
        with _lock:
            return _master_cache["rows"] if _master_cache["day"] == today else {}
    with _lock:
        if _master_cache["day"] != today or _master_cache["rows"] != rows:
            _resolved.clear()
        _master_cache.update({"day": today, "loaded_at": now, "rows": rows})
    return rows


def _instrument_futs(today: date) -> Dict[str, List[Dict[str, Any]]]:
    with _lock:
        if _instr_cache["day"] == today and _instr_cache["futs"] is not None:
            return _instr_cache["futs"]
    futs: Dict[str, List[Dict[str, Any]]] = {}
    try:
        from backend.services.arbitrage_daily_setup_scheduler import _build_mappings, _load_instruments

        _eq, fut_map = _build_mappings(_load_instruments())
        futs = {str(k).strip().upper(): v for k, v in fut_map.items()}
    except Exception as e:
        logger.warning("futures contract resolver: instruments load failed: %s", e)
    with _lock:
        _instr_cache.update({"day": today, "futs": futs})
    return futs


def resolve_current_future(underlying: Any, *, today: Optional[date] = None) -> Optional[Dict[str, Any]]:
    """``{"fut_symbol", "instrument_key", "expiry"}`` for the underlying, or None if unknown."""
    und = str(underlying or "").strip().upper()
    if not und:
        return None
    day = today or ist_today()
    master = _master_rows(day)
    with _lock:
        if (day, und) in _resolved:
            hit = _resolved[(day, und)]
            return dict(hit) if hit else None
    row = master.get(und)
    picked = choose_current_contract(row, None, day)
    if picked is None:
        picked = choose_current_contract(None, _instrument_futs(day).get(und), day)
    with _lock:
        _resolved[(day, und)] = picked
    return dict(picked) if picked else None


def remap_expired_contracts(
    rows: Iterable[Dict[str, Any]],
    *,
    today: Optional[date] = None,
    resolver: Callable[..., Optional[Dict[str, Any]]] = resolve_current_future,
) -> int:
    """Point pick rows whose future has expired at the current contract (display/quotes only).

    Rows without a resolvable current contract keep their key and simply show stale.
    """
    day = today or ist_today()
    n = 0
    for r in rows:
        exp = contract_expiry(r.get("future_symbol"))
        if exp is None or exp >= day:
            continue
        try:
            cur = resolver(r.get("underlying"), today=day)
        except Exception:
            logger.warning("futures contract resolver failed und=%s", r.get("underlying"), exc_info=True)
            cur = None
        if not cur or not cur.get("instrument_key"):
            continue
        r.setdefault("original_instrument_key", r.get("instrument_key"))
        r["instrument_key"] = cur["instrument_key"]
        r["future_symbol"] = cur.get("fut_symbol") or r.get("future_symbol")
        n += 1
    return n


def clear_cache() -> None:
    with _lock:
        _master_cache.update({"day": None, "loaded_at": 0.0, "rows": {}})
        _instr_cache.update({"day": None, "futs": None})
        _resolved.clear()
