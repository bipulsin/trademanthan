"""Resolve current-month NSE stock futures via arbitrage_master (never hardcode expiry)."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from sqlalchemy import text

from backend.database import SessionLocal
from backend.services.arbitrage_universe import INDEX_FUT_UNDERLYINGS
from backend.services.chart_instrument_resolver import lookup_future_lot_size


def normalize_symbols(raw: str | List[str]) -> List[str]:
    """Uppercase, trim, dedupe; preserve first-seen order. Max handled by caller."""
    if isinstance(raw, str):
        parts = raw.replace("\n", ",").split(",")
    else:
        parts = list(raw or [])
    out: List[str] = []
    seen = set()
    for part in parts:
        sym = str(part or "").strip().upper()
        if not sym or sym in seen:
            continue
        seen.add(sym)
        out.append(sym)
    return out


def resolve_future(symbol: str) -> Optional[Dict[str, Any]]:
    """Return stock / future_symbol / future_instrument_key / lot_size for one root."""
    stock = (symbol or "").strip().upper()
    if not stock:
        return None
    if stock in INDEX_FUT_UNDERLYINGS:
        return None
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                """
                SELECT stock,
                       stock_instrument_key,
                       currmth_future_symbol,
                       currmth_future_instrument_key
                FROM arbitrage_master
                WHERE UPPER(TRIM(stock)) = :stock
                LIMIT 1
                """
            ),
            {"stock": stock},
        ).fetchone()
        if not row:
            return None
        fut_sym = str(row[2] or "").strip()
        fut_key = str(row[3] or "").strip()
        if not fut_key:
            return None
        lot = lookup_future_lot_size(
            instrument_key=fut_key,
            trading_symbol=fut_sym or None,
        )
        return {
            "stock": str(row[0] or stock).strip().upper(),
            "equity_instrument_key": str(row[1] or "").strip() or None,
            "future_symbol": fut_sym or stock,
            "future_instrument_key": fut_key,
            "lot_size": int(lot) if lot else None,
        }
    finally:
        db.close()


def validate_against_arbitrage_master(symbols: List[str]) -> Dict[str, Any]:
    """Validate each symbol exists in arbitrage_master with a current-month future."""
    ok: List[Dict[str, Any]] = []
    failed: List[Dict[str, str]] = []
    for sym in symbols:
        resolved = resolve_future(sym)
        if not resolved:
            failed.append({"symbol": sym, "error": "not in arbitrage_master or missing current-month future"})
            continue
        if not resolved.get("lot_size"):
            failed.append({"symbol": sym, "error": "could not resolve lot size for current-month future"})
            continue
        ok.append(resolved)
    return {"ok": ok, "failed": failed}
