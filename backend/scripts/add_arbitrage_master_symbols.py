#!/usr/bin/env python3
"""
Insert one or more NSE underliers into arbitrage_master, then fill instrument /
futures keys from the instruments master and mirror into car_nifty200.

``sector_instrument_key`` is NOT NULL, so each insert derives sector +
sector_instrument_key the same way daily setup does (F&O CSV, then the static
equity sector map). Futures keys are written only for the new symbols so an
on-demand add after the 20th does not rewrite the rest of the book.

  PYTHONPATH=. python backend/scripts/add_arbitrage_master_symbols.py COCHINSHIP
  PYTHONPATH=. python backend/scripts/add_arbitrage_master_symbols.py COCHINSHIP TATASTEEL
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from sqlalchemy import text  # noqa: E402

# Short labels stored on arbitrage_master.sector (see sync_arbitrage_master_sector_from_index.sql).
_SECTOR_LABELS: Dict[str, str] = {
    "NSE_INDEX|Nifty Auto": "Auto",
    "NSE_INDEX|Nifty Bank": "Bank",
    "NSE_INDEX|Nifty Chemicals": "Chemicals",
    "NSE_INDEX|NIFTY CONSR DURBL": "CONSR DURBL",
    "NSE_INDEX|Nifty Consumer Durables": "CONSR DURBL",
    "NSE_INDEX|Nifty Energy": "Energy",
    "NSE_INDEX|Nifty Fin Service": "Fin Service",
    "NSE_INDEX|Nifty Financial Services": "Fin Service",
    "NSE_INDEX|Nifty FMCG": "FMCG",
    "NSE_INDEX|NIFTY HEALTHCARE": "HEALTHCARE",
    "NSE_INDEX|Nifty Infra": "Infra",
    "NSE_INDEX|Nifty IT": "IT",
    "NSE_INDEX|Nifty Media": "Media",
    "NSE_INDEX|Nifty Metal": "Metal",
    "NSE_INDEX|Nifty MS IT Telcm": "MS IT Telcm",
    "NSE_INDEX|Nifty Telecom": "MS IT Telcm",
    "NSE_INDEX|NIFTY OIL AND GAS": "OIL AND GAS",
    "NSE_INDEX|Nifty Pharma": "Pharma",
    "NSE_INDEX|Nifty PSU Bank": "PSU Bank",
    "NSE_INDEX|Nifty Pvt Bank": "Pvt Bank",
    "NSE_INDEX|Nifty Private Bank": "Pvt Bank",
    "NSE_INDEX|Nifty Realty": "Realty",
    "NSE_INDEX|Nifty 50": "Nifty 50",
    "NSE_INDEX|Nifty Serv Sector": "Serv Sector",
    "NSE_INDEX|Nifty Services": "Serv Sector",
    "NSE_INDEX|Nifty Trans Logis": "Trans Logis",
    "NSE_INDEX|Nifty Logistics": "Trans Logis",
}


def sector_label_from_instrument_key(sector_instrument_key: str) -> str:
    """Human sector label for a Nifty sector index instrument key."""
    key = str(sector_instrument_key or "").strip()
    if key in _SECTOR_LABELS:
        return _SECTOR_LABELS[key]
    stripped = key.replace("NSE_INDEX|", "", 1).strip()
    for prefix in ("Nifty ", "NIFTY ", "Nifty", "NIFTY"):
        if stripped.startswith(prefix):
            stripped = stripped[len(prefix) :].strip()
            break
    return stripped or key


def resolve_sector_fields(symbol: str) -> Dict[str, str]:
    """
    Derive sector, sector_index, and sector_instrument_key for an NSE underlier.

    Raises ValueError when the sector index cannot be resolved (insert would
    violate arbitrage_master.sector_instrument_key NOT NULL).
    """
    from backend.services.arbitrage_universe import INDEX_MASTER_SPOT_KEYS
    from backend.services.fno_sector_mapping_csv import load_fno_sector_index_map
    from backend.services.sector_movers import (
        equity_sector_index_instrument_key,
        normalize_sector_instrument_key,
    )

    sym = str(symbol or "").strip().upper()
    if not sym:
        raise ValueError("symbol is required")
    if sym in INDEX_MASTER_SPOT_KEYS:
        sector_key = INDEX_MASTER_SPOT_KEYS[sym]
    else:
        sector_key = normalize_sector_instrument_key(
            load_fno_sector_index_map().get(sym) or equity_sector_index_instrument_key(sym)
        )
    if not sector_key:
        raise ValueError(
            f"{sym}: cannot derive sector_instrument_key "
            "(not in fno_sector_mapping.csv or the static equity sector map)"
        )
    return {
        "stock": sym,
        "sector": sector_label_from_instrument_key(sector_key),
        "sector_index": sector_key,
        "sector_instrument_key": sector_key,
    }


def insert_arbitrage_master_symbols(conn, symbols: Sequence[str]) -> List[Dict[str, str]]:
    """Insert missing rows with sector fields. Existing stocks are left unchanged."""
    inserted: List[Dict[str, str]] = []
    for raw in symbols:
        fields = resolve_sector_fields(raw)
        conn.execute(
            text(
                """
                INSERT INTO arbitrage_master (
                    stock, sector, sector_index, sector_instrument_key
                )
                VALUES (:stock, :sector, :sector_index, :sector_instrument_key)
                ON CONFLICT (stock) DO NOTHING
                """
            ),
            fields,
        )
        inserted.append(fields)
    return inserted


def fill_instrument_keys_for_symbols(conn, symbols: Sequence[str]) -> None:
    """Fill EQ / current / next FUT keys for ``symbols`` only (roll window on)."""
    from backend.services.arbitrage_daily_setup_scheduler import (
        _build_mappings,
        _load_instruments,
        _pick_current_next_futures,
    )

    instruments = _load_instruments()
    eq_map, fut_map = _build_mappings(instruments)
    for raw in symbols:
        stock = str(raw or "").strip().upper()
        current_fut, next_fut = _pick_current_next_futures(
            fut_map.get(stock, []),
            apply_roll_window=True,
        )
        conn.execute(
            text(
                """
                UPDATE arbitrage_master
                SET
                    stock_instrument_key = COALESCE(:stock_key, stock_instrument_key),
                    currmth_future_symbol = :cm_symbol,
                    currmth_future_instrument_key = :cm_key,
                    nextmth_future_symbol = :nm_symbol,
                    nextmth_future_instrement_key = :nm_key
                WHERE UPPER(TRIM(stock)) = :stock
                """
            ),
            {
                "stock": stock,
                "stock_key": eq_map.get(stock),
                "cm_symbol": current_fut.get("trading_symbol") if current_fut else None,
                "cm_key": current_fut.get("instrument_key") if current_fut else None,
                "nm_symbol": next_fut.get("trading_symbol") if next_fut else None,
                "nm_key": next_fut.get("instrument_key") if next_fut else None,
            },
        )


def upsert_car_nifty200(conn, symbols: Iterable[str]) -> None:
    for raw in symbols:
        stock = str(raw or "").strip().upper()
        conn.execute(
            text(
                """
                INSERT INTO car_nifty200 (stock, stock_instrument_key, stock_ltp)
                SELECT m.stock, m.stock_instrument_key, m.stock_ltp
                FROM arbitrage_master m
                WHERE UPPER(TRIM(m.stock)) = :s
                ON CONFLICT (stock) DO UPDATE SET
                    stock_instrument_key = EXCLUDED.stock_instrument_key,
                    stock_ltp = EXCLUDED.stock_ltp
                """
            ),
            {"s": stock},
        )


def verify_symbol_row(conn, symbol: str) -> Optional[Dict]:
    row = conn.execute(
        text(
            """
            SELECT stock,
                   sector,
                   sector_instrument_key,
                   stock_instrument_key,
                   currmth_future_symbol,
                   currmth_future_instrument_key,
                   stock_instrument_key IS NOT NULL AND TRIM(stock_instrument_key) <> '' AS has_eq,
                   currmth_future_instrument_key IS NOT NULL
                     AND TRIM(currmth_future_instrument_key) <> '' AS has_curr_fut,
                   nextmth_future_instrement_key IS NOT NULL
                     AND TRIM(nextmth_future_instrement_key) <> '' AS has_next_fut
            FROM arbitrage_master
            WHERE UPPER(TRIM(stock)) = :s
            """
        ),
        {"s": str(symbol or "").strip().upper()},
    ).mappings().first()
    return dict(row) if row else None


def main() -> int:
    from backend.database import engine

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "symbols",
        nargs="*",
        default=["COCHINSHIP"],
        help="NSE underlying symbols (default: COCHINSHIP)",
    )
    args = ap.parse_args()
    syms = tuple(s.strip().upper() for s in args.symbols if s and str(s).strip())
    if not syms:
        ap.error("at least one symbol required")

    try:
        resolved = [resolve_sector_fields(s) for s in syms]
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    for fields in resolved:
        print(
            "sector",
            fields["stock"],
            ":",
            fields["sector"],
            fields["sector_instrument_key"],
        )

    with engine.begin() as conn:
        insert_arbitrage_master_symbols(conn, syms)
        print("inserted (if missing):", syms)
        fill_instrument_keys_for_symbols(conn, syms)
        print("instrument / futures keys filled for:", syms)
        upsert_car_nifty200(conn, syms)
        print("car_nifty200 upserted for:", syms)

    with engine.connect() as conn:
        missing = False
        for s in syms:
            row = verify_symbol_row(conn, s)
            print("verify", s, ":", row)
            if not row or not row.get("has_eq") or not row.get("has_curr_fut"):
                missing = True
        if missing:
            print("one or more symbols are missing EQ or current-month FUT keys", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
