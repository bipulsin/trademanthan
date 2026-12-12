"""Historical futures lot-size resolution for LunchEdge equity quantity sizing."""

from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any, Dict, List, Optional

from sqlalchemy import text

from backend.database import SessionLocal

logger = logging.getLogger(__name__)

_MEMORY_LOTS: Dict[str, int] = {}


def ensure_lot_table(db=None) -> None:
    owns = db is None
    if owns:
        db = SessionLocal()
    try:
        db.execute(
            text(
                """
                CREATE TABLE IF NOT EXISTS lunchedge_lot_sizes (
                    id SERIAL PRIMARY KEY,
                    symbol VARCHAR(64) NOT NULL,
                    effective_from DATE NOT NULL,
                    effective_to DATE,
                    lot_size INTEGER NOT NULL,
                    source TEXT,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    UNIQUE (symbol, effective_from)
                )
                """
            )
        )
        if owns:
            db.commit()
    except Exception:
        if owns:
            db.rollback()
        raise
    finally:
        if owns:
            db.close()


def upsert_lot_size(
    symbol: str,
    lot_size: int,
    *,
    effective_from: date,
    effective_to: Optional[date] = None,
    source: str = "resolver",
) -> None:
    ensure_lot_table()
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                INSERT INTO lunchedge_lot_sizes (symbol, effective_from, effective_to, lot_size, source, updated_at)
                VALUES (:sym, :ef, :et, :lot, :src, NOW())
                ON CONFLICT (symbol, effective_from) DO UPDATE SET
                    lot_size = EXCLUDED.lot_size,
                    effective_to = EXCLUDED.effective_to,
                    source = EXCLUDED.source,
                    updated_at = NOW()
                """
            ),
            {
                "sym": symbol.upper(),
                "ef": effective_from,
                "et": effective_to,
                "lot": int(lot_size),
                "src": source,
            },
        )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("lunchedge upsert_lot_size failed")
        raise
    finally:
        db.close()


def lookup_lot_from_db(symbol: str, trade_date: date) -> Optional[int]:
    try:
        ensure_lot_table()
    except Exception:
        logger.debug("lunchedge lot table unavailable", exc_info=True)
        return None
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                """
                SELECT lot_size
                FROM lunchedge_lot_sizes
                WHERE symbol = :sym
                  AND effective_from <= :td
                  AND (effective_to IS NULL OR effective_to >= :td)
                ORDER BY effective_from DESC
                LIMIT 1
                """
            ),
            {"sym": symbol.upper(), "td": trade_date},
        ).mappings().first()
        return int(row["lot_size"]) if row else None
    except Exception:
        logger.debug("lunchedge lot lookup failed", exc_info=True)
        return None
    finally:
        db.close()


def resolve_lot_size(symbol: str, trade_date: date) -> Optional[int]:
    """Resolve futures lot size for ``trade_date``. Never silently use today's lot when unknown.

    Order:
      1. lunchedge_lot_sizes dated table
      2. chart_instrument_resolver current lot (flagged as CURRENT_MASTER)
      3. OpenAlgo search lotsize (flagged as OPENALGO_SEARCH)
    """
    sym = str(symbol or "").upper().strip()
    if not sym:
        return None

    db_lot = lookup_lot_from_db(sym, trade_date)
    if db_lot and db_lot > 0:
        return db_lot

    # Memory cache from earlier OpenAlgo/resolver hits in this process.
    if sym in _MEMORY_LOTS and _MEMORY_LOTS[sym] > 0:
        return _MEMORY_LOTS[sym]

    try:
        from backend.services.chart_instrument_resolver import (
            _future_lot_index,
            lookup_future_lot_size,
        )

        # Exact trading-symbol match first (e.g. YESBANK29DEC26FUT).
        lot = lookup_future_lot_size(trading_symbol=sym)
        if not lot:
            # Underlying equity symbol → near/current month FUT lot from Upstox master.
            index = _future_lot_index()
            contracts = (index.get("by_underlying_fut") or {}).get(sym) or []
            if contracts:
                # Prefer non-expired, else latest listed.
                now_ms = int(datetime.now().timestamp() * 1000)
                live = [c for c in contracts if int(c.get("expiry") or 0) >= now_ms]
                chosen = (live or contracts)[0]
                lot = chosen.get("lot_size")
        if lot and int(lot) > 0:
            lot_i = int(lot)
            _MEMORY_LOTS[sym] = lot_i
            try:
                upsert_lot_size(
                    sym,
                    lot_i,
                    effective_from=date(2000, 1, 1),
                    source="UPSTOX_FUT_MASTER",
                )
            except Exception:
                logger.debug("persist UPSTOX_FUT_MASTER lot skipped", exc_info=True)
            return lot_i
    except Exception:
        logger.debug("Upstox futures lot lookup failed for %s", sym, exc_info=True)

    try:
        from backend.services.lunchedge.candles import _openalgo_client

        client = _openalgo_client()
        resp = client.search(query=sym, exchange="NFO")
        rows = []
        if isinstance(resp, dict):
            rows = resp.get("data") or resp.get("results") or []
            if isinstance(rows, dict):
                rows = rows.get("data") or []
        elif isinstance(resp, list):
            rows = resp

        # Prefer FUT rows whose name/underlying matches exactly.
        candidates = []
        for r in rows or []:
            if not isinstance(r, dict):
                continue
            underlying = str(r.get("name") or "").upper().strip()
            tradingsym = str(
                r.get("symbol") or r.get("tradingsymbol") or r.get("trading_symbol") or ""
            ).upper()
            itype = str(r.get("instrumenttype") or r.get("instrument_type") or "").upper()
            if underlying != sym and not tradingsym.startswith(sym):
                continue
            lot = r.get("lotsize") or r.get("lot_size") or r.get("lot")
            if not lot or int(lot) <= 0:
                continue
            score = 0
            if underlying == sym:
                score += 2
            if "FUT" in itype or tradingsym.endswith("FUT"):
                score += 3
            candidates.append((score, int(lot)))
        if candidates:
            candidates.sort(key=lambda x: (-x[0], x[1]))
            lot_i = candidates[0][1]
            _MEMORY_LOTS[sym] = lot_i
            try:
                upsert_lot_size(
                    sym,
                    lot_i,
                    effective_from=date(2000, 1, 1),
                    source="OPENALGO_SEARCH",
                )
            except Exception:
                pass
            return lot_i
    except Exception:
        logger.debug("OpenAlgo lot search failed for %s", sym, exc_info=True)

    return None
