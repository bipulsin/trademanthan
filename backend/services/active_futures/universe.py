"""Current-month stock futures from arbitrage_master (indexes excluded)."""

from __future__ import annotations

from typing import Dict, List

from sqlalchemy import text

from backend.database import SessionLocal
from backend.services.arbitrage_universe import INDEX_FUT_UNDERLYINGS


def load_stock_futures_universe() -> List[Dict[str, str]]:
    """All current-month STOCK futures. Reloads keys so post-expiry rolls apply."""
    if SessionLocal is None:
        return []
    db = SessionLocal()
    try:
        rows = db.execute(
            text(
                """
                SELECT UPPER(TRIM(stock)) AS symbol,
                       TRIM(COALESCE(sector, '')) AS sector,
                       TRIM(COALESCE(sector_index, '')) AS sector_index,
                       TRIM(COALESCE(currmth_future_symbol, '')) AS future_symbol,
                       TRIM(COALESCE(currmth_future_instrument_key, '')) AS future_key,
                       TRIM(COALESCE(stock_instrument_key, '')) AS equity_key
                FROM arbitrage_master
                WHERE stock IS NOT NULL AND TRIM(stock) <> ''
                  AND currmth_future_instrument_key IS NOT NULL
                  AND TRIM(currmth_future_instrument_key) <> ''
                ORDER BY 1
                """
            )
        ).fetchall()
    finally:
        db.close()

    out: List[Dict[str, str]] = []
    seen = set()
    for r in rows:
        sym = str(r[0] or "").strip().upper()
        if not sym or sym in seen:
            continue
        if sym in INDEX_FUT_UNDERLYINGS:
            continue
        seen.add(sym)
        sector = str(r[1] or "").strip() or str(r[2] or "").strip()
        out.append(
            {
                "symbol": sym,
                "sector": sector,
                "future_symbol": str(r[3] or "").strip(),
                "future_key": str(r[4] or "").strip(),
                "equity_key": str(r[5] or "").strip(),
            }
        )
    return out
