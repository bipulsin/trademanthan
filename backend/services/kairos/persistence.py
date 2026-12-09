"""PostgreSQL persistence for TWCTO Kairos (uploads + daily stock states)."""

from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any, Dict, List, Optional

import pytz
from sqlalchemy import text

from backend.database import SessionLocal
from backend.services.kairos.config import BIAS_BEARISH, BIAS_BULLISH

logger = logging.getLogger(__name__)
IST = pytz.timezone("Asia/Kolkata")

_DDL = """
CREATE TABLE IF NOT EXISTS kairos_uploads (
    id SERIAL PRIMARY KEY,
    trade_date DATE NOT NULL,
    filename TEXT,
    total_rows INTEGER NOT NULL DEFAULT 0,
    bullish_count INTEGER NOT NULL DEFAULT 0,
    bearish_count INTEGER NOT NULL DEFAULT 0,
    uploaded_by INTEGER,
    uploaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS ix_kairos_uploads_date ON kairos_uploads(trade_date DESC, id DESC);

CREATE TABLE IF NOT EXISTS kairos_preopen_stocks (
    id SERIAL PRIMARY KEY,
    trade_date DATE NOT NULL,
    upload_id INTEGER REFERENCES kairos_uploads(id) ON DELETE SET NULL,
    symbol VARCHAR(64) NOT NULL,
    instrument_key VARCHAR(128),
    prev_close DOUBLE PRECISION,
    best_bid_qty DOUBLE PRECISION NOT NULL DEFAULT 0,
    best_ask_qty DOUBLE PRECISION NOT NULL DEFAULT 0,
    pct_change DOUBLE PRECISION NOT NULL DEFAULT 0,
    qty_ratio DOUBLE PRECISION NOT NULL DEFAULT 0,
    qty_ratio_infinite BOOLEAN NOT NULL DEFAULT FALSE,
    bias VARCHAR(16) NOT NULL DEFAULT 'NONE',
    sector_badge VARCHAR(8),
    sector_label TEXT,
    ltp DOUBLE PRECISION,
    last_price_at TIMESTAMPTZ,
    first_1m_open DOUBLE PRECISION,
    first_1m_high DOUBLE PRECISION,
    first_1m_low DOUBLE PRECISION,
    first_1m_close DOUBLE PRECISION,
    first_1m_color VARCHAR(16),
    signal_stage VARCHAR(24) NOT NULL DEFAULT 'WATCHING',
    armed_at TIMESTAMPTZ,
    ready_at TIMESTAMPTZ,
    ready_time_hhmm VARCHAR(8),
    ready_trigger_close DOUBLE PRECISION,
    last_bar_time TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (trade_date, symbol)
);
CREATE INDEX IF NOT EXISTS ix_kairos_stocks_date_bias
    ON kairos_preopen_stocks(trade_date, bias, qty_ratio_infinite DESC, qty_ratio DESC);
"""

_tables_ready = False


def ensure_tables() -> None:
    global _tables_ready
    if _tables_ready:
        return
    db = SessionLocal()
    try:
        for stmt in (s.strip() for s in _DDL.split(";") if s.strip()):
            db.execute(text(stmt))
        db.commit()
        _tables_ready = True
    except Exception:
        db.rollback()
        logger.exception("kairos ensure_tables failed")
        raise
    finally:
        db.close()


def _serialize_row(row: Dict[str, Any]) -> Dict[str, Any]:
    out = dict(row)
    for k in ("trade_date",):
        v = out.get(k)
        if isinstance(v, date) and not isinstance(v, datetime):
            out[k] = v.isoformat()
    for k in ("last_price_at", "armed_at", "ready_at", "last_bar_time", "updated_at", "uploaded_at"):
        v = out.get(k)
        if isinstance(v, datetime):
            dt = IST.localize(v) if v.tzinfo is None else v.astimezone(IST)
            out[k] = dt.isoformat()
    return out


def save_upload_batch(
    *,
    trade_date: date,
    filename: str,
    rows: List[Dict[str, Any]],
    uploaded_by: Optional[int] = None,
) -> Dict[str, Any]:
    """Replace trade_date rows atomically with newly uploaded CSV rows."""
    ensure_tables()
    bull_n = sum(1 for r in rows if r.get("bias") == BIAS_BULLISH)
    bear_n = sum(1 for r in rows if r.get("bias") == BIAS_BEARISH)
    db = SessionLocal()
    try:
        up = db.execute(
            text(
                """
                INSERT INTO kairos_uploads (
                    trade_date, filename, total_rows, bullish_count, bearish_count, uploaded_by
                ) VALUES (
                    :td, :fn, :tot, :bull, :bear, :uid
                )
                RETURNING id, trade_date, filename, total_rows, bullish_count, bearish_count, uploaded_by, uploaded_at
                """
            ),
            {
                "td": trade_date,
                "fn": (filename or "preopen.csv")[:255],
                "tot": len(rows),
                "bull": bull_n,
                "bear": bear_n,
                "uid": uploaded_by,
            },
        ).mappings().first()
        upload_id = int(up["id"])

        db.execute(
            text("DELETE FROM kairos_preopen_stocks WHERE trade_date = :td"),
            {"td": trade_date},
        )

        if rows:
            db.execute(
                text(
                    """
                    INSERT INTO kairos_preopen_stocks (
                        trade_date, upload_id, symbol, instrument_key,
                        prev_close, best_bid_qty, best_ask_qty, pct_change,
                        qty_ratio, qty_ratio_infinite, bias,
                        sector_badge, sector_label, signal_stage, updated_at
                    ) VALUES (
                        :trade_date, :upload_id, :symbol, :instrument_key,
                        :prev_close, :best_bid_qty, :best_ask_qty, :pct_change,
                        :qty_ratio, :qty_ratio_infinite, :bias,
                        :sector_badge, :sector_label, 'WATCHING', NOW()
                    )
                    """
                ),
                [
                    {
                        "trade_date": trade_date,
                        "upload_id": upload_id,
                        "symbol": r["symbol"],
                        "instrument_key": r.get("instrument_key"),
                        "prev_close": r.get("prev_close"),
                        "best_bid_qty": float(r.get("best_bid_qty") or 0.0),
                        "best_ask_qty": float(r.get("best_ask_qty") or 0.0),
                        "pct_change": float(r.get("pct_change") or 0.0),
                        "qty_ratio": float(r.get("qty_ratio") or 0.0),
                        "qty_ratio_infinite": bool(r.get("qty_ratio_infinite")),
                        "bias": r.get("bias") or "NONE",
                        "sector_badge": r.get("sector_badge"),
                        "sector_label": r.get("sector_label"),
                    }
                    for r in rows
                ],
            )
        db.commit()
        return _serialize_row(dict(up))
    except Exception:
        db.rollback()
        logger.exception("kairos save_upload_batch failed")
        raise
    finally:
        db.close()


def get_latest_upload(trade_date: date) -> Optional[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text(
                """
                SELECT id, trade_date, filename, total_rows, bullish_count, bearish_count,
                       uploaded_by, uploaded_at
                FROM kairos_uploads
                WHERE trade_date = :td
                ORDER BY id DESC
                LIMIT 1
                """
            ),
            {"td": trade_date},
        ).mappings().first()
        return _serialize_row(dict(row)) if row else None
    finally:
        db.close()


def get_latest_trade_date() -> Optional[date]:
    ensure_tables()
    db = SessionLocal()
    try:
        row = db.execute(
            text("SELECT MAX(trade_date) AS td FROM kairos_uploads")
        ).mappings().first()
        return row["td"] if row and row["td"] else None
    finally:
        db.close()


def list_stocks_for_date(
    trade_date: date,
    *,
    bias: Optional[str] = None,
    filtered_only: bool = False,
) -> List[Dict[str, Any]]:
    ensure_tables()
    db = SessionLocal()
    try:
        where = ["trade_date = :td"]
        params: Dict[str, Any] = {"td": trade_date}
        if bias:
            where.append("bias = :bias")
            params["bias"] = bias
        elif filtered_only:
            where.append("bias IN ('BULLISH', 'BEARISH')")

        rows = db.execute(
            text(
                f"""
                SELECT id, trade_date, upload_id, symbol, instrument_key,
                       prev_close, best_bid_qty, best_ask_qty, pct_change,
                       qty_ratio, qty_ratio_infinite, bias,
                       sector_badge, sector_label,
                       ltp, last_price_at,
                       first_1m_open, first_1m_high, first_1m_low, first_1m_close, first_1m_color,
                       signal_stage, armed_at, ready_at, ready_time_hhmm, ready_trigger_close,
                       last_bar_time, updated_at
                FROM kairos_preopen_stocks
                WHERE {' AND '.join(where)}
                ORDER BY qty_ratio_infinite DESC, qty_ratio DESC, symbol ASC
                """
            ),
            params,
        ).mappings().all()
        return [_serialize_row(dict(r)) for r in rows]
    finally:
        db.close()


def update_stock_live_states(
    trade_date: date,
    updates: List[Dict[str, Any]],
) -> int:
    """Batch-update live LTP, 1m momentum stages, and sector badges."""
    ensure_tables()
    if not updates:
        return 0
    db = SessionLocal()
    try:
        for u in updates:
            db.execute(
                text(
                    """
                    UPDATE kairos_preopen_stocks
                    SET instrument_key = COALESCE(:instrument_key, instrument_key),
                        sector_badge = :sector_badge,
                        sector_label = :sector_label,
                        ltp = COALESCE(:ltp, ltp),
                        last_price_at = COALESCE(:last_price_at, last_price_at),
                        first_1m_open = COALESCE(:first_1m_open, first_1m_open),
                        first_1m_high = COALESCE(:first_1m_high, first_1m_high),
                        first_1m_low = COALESCE(:first_1m_low, first_1m_low),
                        first_1m_close = COALESCE(:first_1m_close, first_1m_close),
                        first_1m_color = COALESCE(:first_1m_color, first_1m_color),
                        signal_stage = COALESCE(:signal_stage, signal_stage),
                        armed_at = COALESCE(:armed_at, armed_at),
                        ready_at = COALESCE(:ready_at, ready_at),
                        ready_time_hhmm = COALESCE(:ready_time_hhmm, ready_time_hhmm),
                        ready_trigger_close = COALESCE(:ready_trigger_close, ready_trigger_close),
                        last_bar_time = COALESCE(:last_bar_time, last_bar_time),
                        updated_at = NOW()
                    WHERE trade_date = :trade_date AND symbol = :symbol
                    """
                ),
                {
                    "trade_date": trade_date,
                    "symbol": u["symbol"],
                    "instrument_key": u.get("instrument_key"),
                    "sector_badge": u.get("sector_badge"),
                    "sector_label": u.get("sector_label"),
                    "ltp": u.get("ltp"),
                    "last_price_at": u.get("last_price_at"),
                    "first_1m_open": u.get("first_1m_open"),
                    "first_1m_high": u.get("first_1m_high"),
                    "first_1m_low": u.get("first_1m_low"),
                    "first_1m_close": u.get("first_1m_close"),
                    "first_1m_color": u.get("first_1m_color"),
                    "signal_stage": u.get("signal_stage"),
                    "armed_at": u.get("armed_at"),
                    "ready_at": u.get("ready_at"),
                    "ready_time_hhmm": u.get("ready_time_hhmm"),
                    "ready_trigger_close": u.get("ready_trigger_close"),
                    "last_bar_time": u.get("last_bar_time"),
                },
            )
        db.commit()
        return len(updates)
    except Exception:
        db.rollback()
        logger.exception("kairos update_stock_live_states failed")
        raise
    finally:
        db.close()
