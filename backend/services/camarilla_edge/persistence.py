"""Postgres tables for Camarilla Edge Master Setup, signals, trades, and scan cursor."""

from __future__ import annotations

import json
import logging
from datetime import date, datetime
from typing import Any, Dict, List, Optional

import pytz
from sqlalchemy import text

from backend.database import SessionLocal

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")

_DDL = """
CREATE TABLE IF NOT EXISTS camarilla_edge_master_config (
    id BIGSERIAL PRIMARY KEY,
    version INTEGER NOT NULL,
    symbols_csv TEXT NOT NULL,
    notes TEXT,
    created_by INTEGER,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    is_current BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS camarilla_edge_master_symbols (
    id BIGSERIAL PRIMARY KEY,
    config_id BIGINT NOT NULL REFERENCES camarilla_edge_master_config(id) ON DELETE CASCADE,
    symbol VARCHAR(64) NOT NULL,
    future_symbol VARCHAR(128),
    future_instrument_key VARCHAR(128),
    lot_size INTEGER,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    active_from TIMESTAMPTZ,
    deactivated_at TIMESTAMPTZ,
    sort_order INTEGER NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (config_id, symbol)
);

CREATE TABLE IF NOT EXISTS camarilla_edge_trades (
    id BIGSERIAL PRIMARY KEY,
    config_id BIGINT,
    config_version INTEGER,
    trade_date DATE NOT NULL,
    symbol VARCHAR(64) NOT NULL,
    future_symbol VARCHAR(128),
    future_instrument_key VARCHAR(128),
    lot_size INTEGER,
    setup VARCHAR(64) NOT NULL,
    direction VARCHAR(8) NOT NULL,
    status VARCHAR(32) NOT NULL,
    signal_time TIMESTAMPTZ,
    entry_time TIMESTAMPTZ,
    exit_time TIMESTAMPTZ,
    entry_price DOUBLE PRECISION,
    exit_price DOUBLE PRECISION,
    stop DOUBLE PRECISION,
    target DOUBLE PRECISION,
    exit_reason VARCHAR(64),
    quantity INTEGER,
    gross_pnl DOUBLE PRECISION,
    costs DOUBLE PRECISION,
    net_pnl DOUBLE PRECISION,
    hold_minutes DOUBLE PRECISION,
    levels_json TEXT,
    idempotency_key VARCHAR(256) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (idempotency_key)
);

CREATE TABLE IF NOT EXISTS camarilla_edge_signals (
    id BIGSERIAL PRIMARY KEY,
    config_id BIGINT,
    config_version INTEGER,
    trade_date DATE NOT NULL,
    symbol VARCHAR(64) NOT NULL,
    future_symbol VARCHAR(128),
    setup VARCHAR(64) NOT NULL,
    direction VARCHAR(8) NOT NULL,
    status VARCHAR(32) NOT NULL,
    signal_time TIMESTAMPTZ NOT NULL,
    trigger_price DOUBLE PRECISION,
    stop DOUBLE PRECISION,
    target DOUBLE PRECISION,
    reason VARCHAR(64),
    levels_json TEXT,
    idempotency_key VARCHAR(256) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (idempotency_key)
);

CREATE TABLE IF NOT EXISTS camarilla_edge_symbol_state (
    symbol VARCHAR(64) PRIMARY KEY,
    trade_date DATE,
    future_symbol VARCHAR(128),
    future_instrument_key VARCHAR(128),
    lot_size INTEGER,
    status VARCHAR(32) NOT NULL DEFAULT 'NO_SETUP',
    last_processed_bar TIMESTAMPTZ,
    last_scan_at TIMESTAMPTZ,
    last_error TEXT,
    open_trade_json TEXT,
    pending_json TEXT,
    levels_json TEXT,
    ltp DOUBLE PRECISION,
    change_pct DOUBLE PRECISION,
    last_bar_time TIMESTAMPTZ,
    vwap DOUBLE PRECISION,
    ema21 DOUBLE PRECISION,
    config_id BIGINT,
    config_version INTEGER,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS camarilla_edge_scan_meta (
    id INTEGER PRIMARY KEY DEFAULT 1,
    last_scan_at TIMESTAMPTZ,
    last_scan_ok BOOLEAN,
    last_error TEXT,
    symbols_scanned INTEGER,
    meta_json TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT camarilla_edge_scan_meta_singleton CHECK (id = 1)
);
"""

_INDEXES = [
    "CREATE INDEX IF NOT EXISTS ix_ce_master_config_current ON camarilla_edge_master_config (is_current)",
    "CREATE INDEX IF NOT EXISTS ix_ce_master_symbols_config ON camarilla_edge_master_symbols (config_id, is_active)",
    "CREATE INDEX IF NOT EXISTS ix_ce_trades_date ON camarilla_edge_trades (trade_date DESC)",
    "CREATE INDEX IF NOT EXISTS ix_ce_trades_symbol ON camarilla_edge_trades (symbol, trade_date DESC)",
    "CREATE INDEX IF NOT EXISTS ix_ce_signals_date ON camarilla_edge_signals (trade_date DESC)",
]


def ensure_tables() -> None:
    db = SessionLocal()
    try:
        for stmt in _DDL.strip().split(";"):
            s = stmt.strip()
            if s:
                db.execute(text(s))
        for idx in _INDEXES:
            try:
                db.execute(text(idx))
            except Exception:
                db.rollback()
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("camarilla_edge ensure_tables failed")
        raise
    finally:
        db.close()


def _aware(dt: Optional[datetime] = None) -> datetime:
    t = dt or datetime.now(IST)
    if t.tzinfo is None:
        return IST.localize(t)
    return t.astimezone(IST)


def upsert_scan_meta(
    *,
    ok: bool,
    symbols_scanned: int = 0,
    error: Optional[str] = None,
    meta: Optional[Dict[str, Any]] = None,
) -> None:
    ensure_tables()
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                INSERT INTO camarilla_edge_scan_meta
                    (id, last_scan_at, last_scan_ok, last_error, symbols_scanned, meta_json, updated_at)
                VALUES (1, NOW(), :ok, :error, :n, :meta, NOW())
                ON CONFLICT (id) DO UPDATE SET
                    last_scan_at = NOW(),
                    last_scan_ok = EXCLUDED.last_scan_ok,
                    last_error = EXCLUDED.last_error,
                    symbols_scanned = EXCLUDED.symbols_scanned,
                    meta_json = EXCLUDED.meta_json,
                    updated_at = NOW()
                """
            ),
            {
                "ok": bool(ok),
                "error": (error or None),
                "n": int(symbols_scanned),
                "meta": json.dumps(meta or {}),
            },
        )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("camarilla_edge upsert_scan_meta failed")
    finally:
        db.close()


def get_scan_meta() -> Dict[str, Any]:
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                """
                SELECT last_scan_at, last_scan_ok, last_error, symbols_scanned, meta_json, updated_at
                FROM camarilla_edge_scan_meta WHERE id = 1
                """
            )
        ).mappings().fetchone()
        if not row:
            return {
                "last_scan_at": None,
                "last_scan_ok": None,
                "last_error": None,
                "symbols_scanned": 0,
            }
        meta = {}
        try:
            meta = json.loads(row["meta_json"] or "{}")
        except Exception:
            meta = {}
        return {
            "last_scan_at": row["last_scan_at"].isoformat() if row["last_scan_at"] else None,
            "last_scan_ok": row["last_scan_ok"],
            "last_error": row["last_error"],
            "symbols_scanned": row["symbols_scanned"] or 0,
            "meta": meta,
            "updated_at": row["updated_at"].isoformat() if row["updated_at"] else None,
        }
    finally:
        db.close()


def upsert_symbol_state(payload: Dict[str, Any]) -> None:
    ensure_tables()
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                INSERT INTO camarilla_edge_symbol_state (
                    symbol, trade_date, future_symbol, future_instrument_key, lot_size,
                    status, last_processed_bar, last_scan_at, last_error,
                    open_trade_json, pending_json, levels_json,
                    ltp, change_pct, last_bar_time, vwap, ema21,
                    config_id, config_version, updated_at
                ) VALUES (
                    :symbol, :trade_date, :future_symbol, :future_instrument_key, :lot_size,
                    :status, :last_processed_bar, NOW(), :last_error,
                    :open_trade_json, :pending_json, :levels_json,
                    :ltp, :change_pct, :last_bar_time, :vwap, :ema21,
                    :config_id, :config_version, NOW()
                )
                ON CONFLICT (symbol) DO UPDATE SET
                    trade_date = EXCLUDED.trade_date,
                    future_symbol = EXCLUDED.future_symbol,
                    future_instrument_key = EXCLUDED.future_instrument_key,
                    lot_size = EXCLUDED.lot_size,
                    status = EXCLUDED.status,
                    last_processed_bar = COALESCE(EXCLUDED.last_processed_bar, camarilla_edge_symbol_state.last_processed_bar),
                    last_scan_at = NOW(),
                    last_error = EXCLUDED.last_error,
                    open_trade_json = EXCLUDED.open_trade_json,
                    pending_json = EXCLUDED.pending_json,
                    levels_json = EXCLUDED.levels_json,
                    ltp = EXCLUDED.ltp,
                    change_pct = EXCLUDED.change_pct,
                    last_bar_time = EXCLUDED.last_bar_time,
                    vwap = EXCLUDED.vwap,
                    ema21 = EXCLUDED.ema21,
                    config_id = EXCLUDED.config_id,
                    config_version = EXCLUDED.config_version,
                    updated_at = NOW()
                """
            ),
            payload,
        )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("camarilla_edge upsert_symbol_state failed symbol=%s", payload.get("symbol"))
    finally:
        db.close()


def list_symbol_states() -> List[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        rows = db.execute(text("SELECT * FROM camarilla_edge_symbol_state ORDER BY symbol")).mappings().fetchall()
        out = []
        for r in rows:
            d = dict(r)
            for key in ("open_trade_json", "pending_json", "levels_json"):
                try:
                    d[key.replace("_json", "")] = json.loads(d.get(key) or "null")
                except Exception:
                    d[key.replace("_json", "")] = None
            for ts in ("last_processed_bar", "last_scan_at", "last_bar_time", "updated_at"):
                if d.get(ts) is not None:
                    d[ts] = d[ts].isoformat()
            if d.get("trade_date") is not None:
                d["trade_date"] = d["trade_date"].isoformat()
            out.append(d)
        return out
    finally:
        db.close()


def get_symbol_state(symbol: str) -> Optional[Dict[str, Any]]:
    sym = (symbol or "").strip().upper()
    for row in list_symbol_states():
        if row.get("symbol") == sym:
            return row
    return None


def upsert_trade_row(row: Dict[str, Any]) -> None:
    ensure_tables()
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                INSERT INTO camarilla_edge_trades (
                    config_id, config_version, trade_date, symbol, future_symbol,
                    future_instrument_key, lot_size, setup, direction, status,
                    signal_time, entry_time, exit_time, entry_price, exit_price,
                    stop, target, exit_reason, quantity, gross_pnl, costs, net_pnl,
                    hold_minutes, levels_json, idempotency_key, updated_at
                ) VALUES (
                    :config_id, :config_version, :trade_date, :symbol, :future_symbol,
                    :future_instrument_key, :lot_size, :setup, :direction, :status,
                    :signal_time, :entry_time, :exit_time, :entry_price, :exit_price,
                    :stop, :target, :exit_reason, :quantity, :gross_pnl, :costs, :net_pnl,
                    :hold_minutes, :levels_json, :idempotency_key, NOW()
                )
                ON CONFLICT (idempotency_key) DO UPDATE SET
                    status = EXCLUDED.status,
                    exit_time = COALESCE(EXCLUDED.exit_time, camarilla_edge_trades.exit_time),
                    exit_price = COALESCE(EXCLUDED.exit_price, camarilla_edge_trades.exit_price),
                    exit_reason = COALESCE(EXCLUDED.exit_reason, camarilla_edge_trades.exit_reason),
                    gross_pnl = COALESCE(EXCLUDED.gross_pnl, camarilla_edge_trades.gross_pnl),
                    costs = COALESCE(EXCLUDED.costs, camarilla_edge_trades.costs),
                    net_pnl = COALESCE(EXCLUDED.net_pnl, camarilla_edge_trades.net_pnl),
                    hold_minutes = COALESCE(EXCLUDED.hold_minutes, camarilla_edge_trades.hold_minutes),
                    updated_at = NOW()
                """
            ),
            row,
        )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("camarilla_edge upsert_trade_row failed key=%s", row.get("idempotency_key"))
    finally:
        db.close()


def upsert_signal_row(row: Dict[str, Any]) -> None:
    ensure_tables()
    db = SessionLocal()
    try:
        db.execute(
            text(
                """
                INSERT INTO camarilla_edge_signals (
                    config_id, config_version, trade_date, symbol, future_symbol,
                    setup, direction, status, signal_time, trigger_price, stop, target,
                    reason, levels_json, idempotency_key, updated_at
                ) VALUES (
                    :config_id, :config_version, :trade_date, :symbol, :future_symbol,
                    :setup, :direction, :status, :signal_time, :trigger_price, :stop, :target,
                    :reason, :levels_json, :idempotency_key, NOW()
                )
                ON CONFLICT (idempotency_key) DO UPDATE SET
                    status = EXCLUDED.status,
                    reason = COALESCE(EXCLUDED.reason, camarilla_edge_signals.reason),
                    updated_at = NOW()
                """
            ),
            row,
        )
        db.commit()
    except Exception:
        db.rollback()
        logger.exception("camarilla_edge upsert_signal_row failed key=%s", row.get("idempotency_key"))
    finally:
        db.close()


def fetch_trades(
    *,
    date_from: Optional[date] = None,
    date_to: Optional[date] = None,
    symbol: Optional[str] = None,
    limit: int = 500,
) -> List[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        clauses = ["1=1"]
        params: Dict[str, Any] = {"limit": int(limit)}
        if date_from is not None:
            clauses.append("trade_date >= :date_from")
            params["date_from"] = date_from
        if date_to is not None:
            clauses.append("trade_date <= :date_to")
            params["date_to"] = date_to
        if symbol:
            clauses.append("symbol = :symbol")
            params["symbol"] = symbol.strip().upper()
        sql = f"""
            SELECT * FROM camarilla_edge_trades
            WHERE {' AND '.join(clauses)}
            ORDER BY COALESCE(exit_time, entry_time, signal_time) DESC
            LIMIT :limit
        """
        rows = db.execute(text(sql), params).mappings().fetchall()
        out = []
        for r in rows:
            d = dict(r)
            for ts in ("signal_time", "entry_time", "exit_time", "created_at", "updated_at"):
                if d.get(ts) is not None:
                    d[ts] = d[ts].isoformat()
            if d.get("trade_date") is not None:
                d["trade_date"] = d["trade_date"].isoformat()
            out.append(d)
        return out
    finally:
        db.close()


def trade_stats_today() -> Dict[str, Any]:
    ensure_tables()
    today = _aware().date()
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                """
                SELECT
                    COUNT(*) FILTER (WHERE status = 'CLOSED') AS closed_today,
                    COALESCE(SUM(net_pnl) FILTER (WHERE status = 'CLOSED'), 0) AS realised_pnl,
                    COUNT(*) FILTER (WHERE direction = 'LONG' AND status = 'CLOSED') AS buy_closed,
                    COUNT(*) FILTER (WHERE direction = 'SHORT' AND status = 'CLOSED') AS sell_closed
                FROM camarilla_edge_trades
                WHERE trade_date = :today
                """
            ),
            {"today": today},
        ).mappings().fetchone()
        return dict(row or {})
    finally:
        db.close()
