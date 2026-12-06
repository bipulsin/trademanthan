"""Master Setup — authoritative Camarilla Edge universe once saved by admin."""

from __future__ import annotations

import logging
from datetime import datetime
from typing import Any, Dict, List, Optional

import pytz
from sqlalchemy import text

from backend.database import SessionLocal
from backend.services.camarilla_edge.config import DEFAULT_SEED_SYMBOLS, MAX_ACTIVE_SYMBOLS
from backend.services.camarilla_edge.contracts import normalize_symbols, validate_against_arbitrage_master
from backend.services.camarilla_edge.persistence import ensure_tables

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")


class MasterSetupError(ValueError):
    """Validation / save failure that must not replace the last good config."""


def _aware(dt: Optional[datetime] = None) -> datetime:
    t = dt or datetime.now(IST)
    if t.tzinfo is None:
        return IST.localize(t)
    return t.astimezone(IST)


def get_current_config(db=None) -> Optional[Dict[str, Any]]:
    ensure_tables()
    own = db is None
    if own:
        db = SessionLocal()
    try:
        row = db.execute(
            text(
                """
                SELECT id, version, symbols_csv, notes, created_by, created_at, is_current
                FROM camarilla_edge_master_config
                WHERE is_current = TRUE
                ORDER BY id DESC
                LIMIT 1
                """
            )
        ).mappings().fetchone()
        if not row:
            return None
        symbols = list_symbols_for_config(int(row["id"]), db=db)
        return {
            "id": int(row["id"]),
            "version": int(row["version"]),
            "symbols_csv": row["symbols_csv"],
            "notes": row["notes"],
            "created_by": row["created_by"],
            "created_at": row["created_at"].isoformat() if row["created_at"] else None,
            "is_current": bool(row["is_current"]),
            "symbols": symbols,
        }
    finally:
        if own:
            db.close()


def list_symbols_for_config(config_id: int, db=None) -> List[Dict[str, Any]]:
    own = db is None
    if own:
        db = SessionLocal()
    try:
        rows = db.execute(
            text(
                """
                SELECT id, config_id, symbol, future_symbol, future_instrument_key, lot_size,
                       is_active, active_from, deactivated_at, sort_order
                FROM camarilla_edge_master_symbols
                WHERE config_id = :cid
                ORDER BY sort_order ASC, symbol ASC
                """
            ),
            {"cid": int(config_id)},
        ).mappings().fetchall()
        out = []
        for r in rows:
            out.append(
                {
                    "id": int(r["id"]),
                    "config_id": int(r["config_id"]),
                    "symbol": r["symbol"],
                    "future_symbol": r["future_symbol"],
                    "future_instrument_key": r["future_instrument_key"],
                    "lot_size": r["lot_size"],
                    "is_active": bool(r["is_active"]),
                    "active_from": r["active_from"].isoformat() if r["active_from"] else None,
                    "deactivated_at": r["deactivated_at"].isoformat() if r["deactivated_at"] else None,
                    "sort_order": int(r["sort_order"] or 0),
                }
            )
        return out
    finally:
        if own:
            db.close()


def get_active_universe() -> List[Dict[str, Any]]:
    """Active symbols from current Master Setup only (never independent Top 10)."""
    cfg = get_current_config()
    if not cfg:
        return []
    return [s for s in cfg.get("symbols") or [] if s.get("is_active")]


def list_audit_history(limit: int = 20) -> List[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        rows = db.execute(
            text(
                """
                SELECT id, version, symbols_csv, notes, created_by, created_at, is_current
                FROM camarilla_edge_master_config
                ORDER BY version DESC, id DESC
                LIMIT :lim
                """
            ),
            {"lim": int(limit)},
        ).mappings().fetchall()
        return [
            {
                "id": int(r["id"]),
                "version": int(r["version"]),
                "symbols_csv": r["symbols_csv"],
                "notes": r["notes"],
                "created_by": r["created_by"],
                "created_at": r["created_at"].isoformat() if r["created_at"] else None,
                "is_current": bool(r["is_current"]),
            }
            for r in rows
        ]
    finally:
        db.close()


def save_setup(
    symbols_csv: str,
    *,
    created_by: Optional[int] = None,
    notes: Optional[str] = None,
) -> Dict[str, Any]:
    """Validate + replace current universe. Failed save leaves last good config intact."""
    symbols = normalize_symbols(symbols_csv)
    if not symbols:
        raise MasterSetupError("empty universe is not allowed")
    if len(symbols) > MAX_ACTIVE_SYMBOLS:
        raise MasterSetupError(f"max {MAX_ACTIVE_SYMBOLS} symbols allowed")
    checked = validate_against_arbitrage_master(symbols)
    if checked["failed"]:
        detail = ", ".join(f"{f['symbol']}: {f['error']}" for f in checked["failed"])
        raise MasterSetupError(f"validation failed — {detail}")

    ensure_tables()
    db = SessionLocal()
    try:
        # Next version from max (do not clear current until insert succeeds)
        ver_row = db.execute(
            text("SELECT COALESCE(MAX(version), 0) FROM camarilla_edge_master_config")
        ).fetchone()
        next_ver = int(ver_row[0] or 0) + 1
        csv_norm = ",".join(symbols)
        ins = db.execute(
            text(
                """
                INSERT INTO camarilla_edge_master_config
                    (version, symbols_csv, notes, created_by, created_at, is_current)
                VALUES (:version, :csv, :notes, :created_by, NOW(), FALSE)
                RETURNING id
                """
            ),
            {
                "version": next_ver,
                "csv": csv_norm,
                "notes": notes,
                "created_by": created_by,
            },
        ).fetchone()
        config_id = int(ins[0])
        now = _aware()
        for i, row in enumerate(checked["ok"]):
            db.execute(
                text(
                    """
                    INSERT INTO camarilla_edge_master_symbols (
                        config_id, symbol, future_symbol, future_instrument_key, lot_size,
                        is_active, active_from, sort_order, created_at, updated_at
                    ) VALUES (
                        :config_id, :symbol, :future_symbol, :future_instrument_key, :lot_size,
                        TRUE, :active_from, :sort_order, NOW(), NOW()
                    )
                    """
                ),
                {
                    "config_id": config_id,
                    "symbol": row["stock"],
                    "future_symbol": row["future_symbol"],
                    "future_instrument_key": row["future_instrument_key"],
                    "lot_size": row["lot_size"],
                    "active_from": now,
                    "sort_order": i,
                },
            )
        db.execute(text("UPDATE camarilla_edge_master_config SET is_current = FALSE WHERE is_current = TRUE"))
        db.execute(
            text("UPDATE camarilla_edge_master_config SET is_current = TRUE WHERE id = :id"),
            {"id": config_id},
        )
        db.commit()
        return get_current_config(db=db) or {"id": config_id, "version": next_ver}
    except MasterSetupError:
        db.rollback()
        raise
    except Exception as exc:
        db.rollback()
        logger.exception("camarilla_edge save_setup failed")
        raise MasterSetupError(f"save failed; previous config retained ({exc})") from exc
    finally:
        db.close()


def update_symbol_activity(changes: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Activate/deactivate symbols on the current config. Keeps history; max 10 active."""
    cfg = get_current_config()
    if not cfg:
        raise MasterSetupError("no Master Setup saved yet")
    by_symbol = {s["symbol"]: s for s in cfg["symbols"]}
    proposed = {s["symbol"]: bool(s["is_active"]) for s in cfg["symbols"]}
    for ch in changes or []:
        sym = str(ch.get("symbol") or "").strip().upper()
        if sym not in by_symbol:
            raise MasterSetupError(f"unknown symbol in current setup: {sym}")
        if "is_active" in ch:
            proposed[sym] = bool(ch["is_active"])
    active_count = sum(1 for v in proposed.values() if v)
    if active_count < 1:
        raise MasterSetupError("empty active universe is not allowed")
    if active_count > MAX_ACTIVE_SYMBOLS:
        raise MasterSetupError(f"max {MAX_ACTIVE_SYMBOLS} active symbols allowed")

    ensure_tables()
    db = SessionLocal()
    try:
        now = _aware()
        for sym, active in proposed.items():
            prev = bool(by_symbol[sym]["is_active"])
            if prev == active:
                continue
            if active:
                # Re-resolve futures on reactivation
                from backend.services.camarilla_edge.contracts import resolve_future

                resolved = resolve_future(sym)
                if not resolved:
                    raise MasterSetupError(f"cannot activate {sym}: futures resolve failed")
                db.execute(
                    text(
                        """
                        UPDATE camarilla_edge_master_symbols
                        SET is_active = TRUE,
                            active_from = :af,
                            deactivated_at = NULL,
                            future_symbol = :fs,
                            future_instrument_key = :fk,
                            lot_size = :lot,
                            updated_at = NOW()
                        WHERE config_id = :cid AND symbol = :sym
                        """
                    ),
                    {
                        "af": now,
                        "fs": resolved["future_symbol"],
                        "fk": resolved["future_instrument_key"],
                        "lot": resolved["lot_size"],
                        "cid": cfg["id"],
                        "sym": sym,
                    },
                )
            else:
                db.execute(
                    text(
                        """
                        UPDATE camarilla_edge_master_symbols
                        SET is_active = FALSE,
                            deactivated_at = :da,
                            updated_at = NOW()
                        WHERE config_id = :cid AND symbol = :sym
                        """
                    ),
                    {"da": now, "cid": cfg["id"], "sym": sym},
                )
        db.commit()
        return get_current_config(db=db) or cfg
    except MasterSetupError:
        db.rollback()
        raise
    except Exception as exc:
        db.rollback()
        logger.exception("camarilla_edge update_symbol_activity failed")
        raise MasterSetupError(f"save changes failed; previous state retained ({exc})") from exc
    finally:
        db.close()


def ensure_seed_if_empty(*, created_by: Optional[int] = None) -> Optional[Dict[str, Any]]:
    """Seed baseline 10 only when no Master Setup exists yet."""
    ensure_tables()
    current = get_current_config()
    if current:
        return current
    try:
        return save_setup(
            ",".join(DEFAULT_SEED_SYMBOLS),
            created_by=created_by,
            notes="initial seed (baseline 10)",
        )
    except MasterSetupError as exc:
        logger.warning("camarilla_edge seed skipped: %s", exc)
        return None
