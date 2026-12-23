"""Resolve Trade Log manual/missed symbols against the NSE instruments master.

Accepts NSE cash (EQ/BE) and NSE F&O (futures and options). Does not consult
arbitrage_master. A miss returns None so the caller can reject the symbol.
"""
from __future__ import annotations

import json
import logging
import re
from datetime import datetime
from functools import lru_cache
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pytz

from backend.config import get_instruments_file_path

logger = logging.getLogger(__name__)

IST = pytz.timezone("Asia/Kolkata")
UNKNOWN_SYMBOL_MSG = "symbol not found in instruments master"

_EQ_TYPES = frozenset({"EQ", "BE"})
_FO_TYPES = frozenset({"FUT", "CE", "PE"})
_COMPACT = re.compile(r"[^A-Z0-9]")


def _norm(value: Any) -> str:
    return str(value or "").strip().upper()


def _compact(value: Any) -> str:
    return _COMPACT.sub("", _norm(value))


def _lot(inst: Dict[str, Any]) -> Optional[int]:
    raw = inst.get("lot_size") if inst.get("lot_size") is not None else inst.get("lotSize")
    try:
        lot = int(float(raw))
    except (TypeError, ValueError):
        return None
    return lot if lot > 0 else None


def _sector_for_underlying(underlying: str) -> Optional[str]:
    und = _norm(underlying)
    if not und:
        return None
    try:
        from backend.services.active_futures.sectors import SECTOR_INDEX_NAMES
        from backend.services.arbitrage_universe import INDEX_MASTER_SPOT_KEYS
        from backend.services.fno_sector_mapping_csv import load_fno_sector_index_map
        from backend.services.sector_movers import (
            equity_sector_index_instrument_key,
            normalize_sector_instrument_key,
        )

        if und in INDEX_MASTER_SPOT_KEYS:
            key = INDEX_MASTER_SPOT_KEYS[und]
        else:
            key = normalize_sector_instrument_key(
                load_fno_sector_index_map().get(und) or equity_sector_index_instrument_key(und)
            )
        if not key:
            return None
        return SECTOR_INDEX_NAMES.get(key) or key.replace("NSE_INDEX|", "").strip() or None
    except Exception:
        return None


def _empty_catalog() -> Dict[str, Any]:
    return {
        "eq": {},
        "fut_by_und": {},
        "fut_by_ts": {},
        "opt_by_und": {},
        "by_ts": {},
        "by_compact": {},
        "by_key": {},
        "search": [],
    }


def build_catalog(instruments: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """Index NSE EQ/BE and NSE FO rows for lookup and search."""
    cat = _empty_catalog()
    search: List[Dict[str, str]] = []
    seen_search = set()

    def _add_search(symbol: str, label: str, kind: str, underlying: str) -> None:
        key = (symbol, kind)
        if not symbol or key in seen_search:
            return
        seen_search.add(key)
        search.append(
            {
                "symbol": symbol,
                "label": label,
                "kind": kind,
                "underlying": underlying,
            }
        )

    for inst in instruments:
        if not isinstance(inst, dict):
            continue
        segment = _norm(inst.get("segment"))
        itype = _norm(inst.get("instrument_type"))
        ts = str(inst.get("trading_symbol") or "").strip()
        ikey = str(inst.get("instrument_key") or "").strip()
        if not ts or not ikey:
            continue
        ts_u = ts.upper()
        if segment == "NSE_EQ" and itype in _EQ_TYPES:
            cat["eq"][ts_u] = inst
            cat["by_ts"][ts_u] = inst
            cat["by_compact"][_compact(ts)] = inst
            cat["by_key"][ikey] = inst
            _add_search(ts_u, f"{ts_u} · cash", "EQ", ts_u)
            continue
        if segment != "NSE_FO" or itype not in _FO_TYPES:
            continue
        und = _norm(inst.get("underlying_symbol"))
        if not und and itype == "FUT" and " FUT " in ts_u:
            und = ts_u.split(" FUT ", 1)[0].strip()
        if not und and itype in ("CE", "PE"):
            und = ts_u.split(" ", 1)[0].strip()
        cat["by_ts"][ts_u] = inst
        cat["by_compact"][_compact(ts)] = inst
        cat["by_key"][ikey] = inst
        if itype == "FUT":
            cat["fut_by_ts"][ts_u] = inst
            if und:
                cat["fut_by_und"].setdefault(und, []).append(inst)
                _add_search(und, f"{und} · current-month future", "FUT", und)
            _add_search(ts_u, ts, "FUT", und or ts_u)
        elif und:
            cat["opt_by_und"].setdefault(und, []).append(inst)

    for und, rows in cat["fut_by_und"].items():
        rows.sort(key=lambda x: int(x.get("expiry") or 0))
        _add_search(und, f"{und} · current-month future", "FUT", und)

    # Bare F&O tickers resolve to the current-month future; cash uses SYMBOL-EQ.
    rewritten: List[Dict[str, str]] = []
    seen_rw = set()
    fut_unders = set(cat["fut_by_und"])
    for row in search:
        item = dict(row)
        if item.get("kind") == "EQ" and item.get("underlying") in fut_unders:
            item["symbol"] = f"{item['underlying']}-EQ"
            item["label"] = f"{item['underlying']} · cash"
        key = (item.get("symbol"), item.get("kind"))
        if key in seen_rw:
            continue
        seen_rw.add(key)
        rewritten.append(item)
    cat["search"] = rewritten
    return cat


@lru_cache(maxsize=1)
def load_catalog() -> Dict[str, Any]:
    path = get_instruments_file_path()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        logger.warning("trade_log instruments master unavailable: %s", exc)
        return _empty_catalog()
    if not isinstance(data, list):
        return _empty_catalog()
    return build_catalog(data)


def _catalog(catalog: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    return catalog if catalog is not None else load_catalog()


def _pick_current_future(
    contracts: Sequence[Dict[str, Any]],
    as_of: Optional[datetime] = None,
) -> Optional[Dict[str, Any]]:
    from backend.services.stock_option_signals import _pick_currmth_fut_as_of

    when = as_of or datetime.now(IST)
    return _pick_currmth_fut_as_of(list(contracts), when)


def _resolved(
    inst: Dict[str, Any],
    *,
    symbol: str,
    instrument_type: str,
    underlying: str,
    contract: Optional[str] = None,
    extra: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    und = _norm(underlying) or _norm(symbol)
    out: Dict[str, Any] = {
        "symbol": symbol,
        "contract": contract or str(inst.get("trading_symbol") or "").strip() or None,
        "instrument_type": instrument_type,
        "instrument_key": str(inst.get("instrument_key") or "").strip() or None,
        "lot_size": _lot(inst),
        "underlying": und or None,
        "sector": _sector_for_underlying(und),
        "future_symbol": None,
        "master_ok": True,
    }
    if extra:
        out.update(extra)
    return out


def _resolve_option(
    opt: Dict[str, Any],
    cat: Dict[str, Any],
    as_of: Optional[datetime],
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    from backend.services.stock_option_signals import (
        expiry_date_from_instrument,
        find_option_instrument_by_key,
        format_contract_mmm_yyyy,
        lookup_option_instrument_key,
    )

    und = _norm(opt["underlying"])
    month = None
    fut = _pick_current_future(cat["fut_by_und"].get(und) or [], as_of)
    if fut:
        exp = expiry_date_from_instrument(fut)
        if exp is not None:
            month = format_contract_mmm_yyyy(exp)
    options = list(cat["opt_by_und"].get(und) or [])
    if not month and options:
        dated = []
        for inst in options:
            exp = expiry_date_from_instrument(inst)
            if exp is not None:
                dated.append((exp, inst))
        dated.sort(key=lambda x: x[0])
        when = (as_of or datetime.now(IST)).date()
        upcoming = [d for d in dated if d[0] >= when]
        pick = upcoming[0][0] if upcoming else (dated[-1][0] if dated else None)
        if pick is not None:
            month = format_contract_mmm_yyyy(pick)
    if not month:
        return None, f"option contract not found for {opt['display']}"
    ikey = lookup_option_instrument_key(
        und, opt["strike"], opt["right"], month, instruments=options or None
    )
    inst = find_option_instrument_by_key(ikey, options or None) if ikey else None
    if not inst:
        # Catalog may be empty in tests that stub lookup; fall back to live master.
        if not options:
            ikey = lookup_option_instrument_key(und, opt["strike"], opt["right"], month)
            inst = find_option_instrument_by_key(ikey) if ikey else None
    if not inst:
        return None, f"option contract not found for {opt['display']} ({month})"
    resolved = _resolved(
        inst,
        symbol=opt["display"],
        instrument_type="OPT",
        underlying=und,
        extra={
            "future_symbol": str(fut.get("trading_symbol") or "").strip() if fut else None,
            "option_expiry": month,
            "strike": opt["strike"],
            "option_right": opt["right"],
        },
    )
    return resolved, None


def resolve_instrument(
    symbol_raw: str,
    *,
    catalog: Optional[Dict[str, Any]] = None,
    as_of: Optional[datetime] = None,
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """
    Resolve a manual-trade symbol to an instruments-master row.

    Returns ``(resolved, None)`` on success or ``(None, error_message)``.
    """
    from backend.services.trade_log_journal import normalize_underlying, parse_option_symbol

    token = str(symbol_raw or "").strip()
    if not token:
        return None, UNKNOWN_SYMBOL_MSG
    cat = _catalog(catalog)
    raw_u = token.upper()

    opt = parse_option_symbol(token)
    if opt:
        return _resolve_option(opt, cat, as_of)

    cash_hint = raw_u.endswith("-EQ")
    lookup = raw_u[:-3] if cash_hint else raw_u

    inst = cat["by_key"].get(token) or cat["by_key"].get(raw_u)
    if inst is None:
        inst = (
            cat["fut_by_ts"].get(lookup)
            or cat["by_ts"].get(lookup)
            or cat["by_compact"].get(_compact(lookup))
        )

    if inst is not None:
        segment = _norm(inst.get("segment"))
        itype = _norm(inst.get("instrument_type"))
        ts = str(inst.get("trading_symbol") or "").strip()
        und = _norm(inst.get("underlying_symbol")) or ts.upper()
        fut_under = und if und in cat["fut_by_und"] else ts.upper()
        has_fut = bool(cat["fut_by_und"].get(fut_under) or cat["fut_by_und"].get(ts.upper()))
        if segment == "NSE_EQ" and (cash_hint or not has_fut):
            return (
                _resolved(inst, symbol=ts.upper(), instrument_type="EQ", underlying=ts.upper()),
                None,
            )
        if itype == "FUT":
            und = und.split(" FUT ", 1)[0].strip() if " FUT " in und else und
            if not und and " FUT " in ts.upper():
                und = ts.upper().split(" FUT ", 1)[0].strip()
            return (
                _resolved(
                    inst,
                    symbol=und or ts.upper(),
                    instrument_type="FUT",
                    underlying=und or ts.upper(),
                    extra={"future_symbol": ts},
                ),
                None,
            )
        if itype in ("CE", "PE"):
            return (
                _resolved(
                    inst,
                    symbol=ts.upper(),
                    instrument_type="OPT",
                    underlying=und,
                    extra={"option_right": itype},
                ),
                None,
            )

    if cash_hint:
        eq = cat["eq"].get(lookup)
        if eq:
            return (
                _resolved(eq, symbol=lookup, instrument_type="EQ", underlying=lookup),
                None,
            )
        return None, UNKNOWN_SYMBOL_MSG

    under = normalize_underlying(token)
    if not under:
        return None, UNKNOWN_SYMBOL_MSG

    futs = cat["fut_by_und"].get(under) or []
    if futs:
        fut = _pick_current_future(futs, as_of)
        if not fut:
            return None, f"current-month future not found for {under}"
        ts = str(fut.get("trading_symbol") or "").strip()
        return (
            _resolved(
                fut,
                symbol=under,
                instrument_type="FUT",
                underlying=under,
                extra={"future_symbol": ts},
            ),
            None,
        )

    eq = cat["eq"].get(under) or cat["eq"].get(raw_u)
    if eq:
        ts = str(eq.get("trading_symbol") or under).strip().upper()
        return _resolved(eq, symbol=ts, instrument_type="EQ", underlying=ts), None

    return None, UNKNOWN_SYMBOL_MSG


def search_instruments(
    query: str,
    *,
    limit: int = 20,
    catalog: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, str]]:
    """Prefix / substring search over NSE cash symbols and F&O underlyings/contracts."""
    q = _norm(query)
    if not q:
        return []
    cat = _catalog(catalog)
    scored: List[Tuple[int, str, Dict[str, str]]] = []
    seen = set()
    for row in cat.get("search") or []:
        symbol = _norm(row.get("symbol"))
        label = _norm(row.get("label"))
        und = _norm(row.get("underlying"))
        hay = " ".join((symbol, label, und))
        if q not in hay and q not in _compact(symbol) and q not in _compact(und):
            continue
        kind = _norm(row.get("kind"))
        seen_key = (symbol, kind)
        if seen_key in seen:
            continue
        seen.add(seen_key)
        if symbol == q or und == q:
            rank = 0
        elif symbol.startswith(q) or und.startswith(q):
            rank = 1
        else:
            rank = 2
        scored.append((rank, symbol, row))
    scored.sort(key=lambda x: (x[0], x[1]))
    return [item[2] for item in scored[: max(1, int(limit))]]
